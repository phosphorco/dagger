package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/dagger/dagger/engine/engineutil"
	"github.com/stretchr/testify/require"
)

func TestShortExecutionCapacityHTTPDoesNotCreateSession(t *testing.T) {
	var actualWires [][]byte
	for _, limit := range []int{0, 2, 3, 4, 8, 16} {
		admission, err := newExecutionParallelism(limit)
		require.NoError(t, err)
		srv := &Server{engineInstanceID: "actual engine instance", engineUtilOpts: &engineutil.Opts{ParallelismSem: admission}}
		recorder := httptest.NewRecorder()
		srv.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/execution-admission", nil))
		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "no-store", recorder.Header().Get("Cache-Control"))
		require.Equal(t, "application/json", recorder.Header().Get("Content-Type"))
		require.LessOrEqual(t, recorder.Body.Len(), 4096)
		actualWires = append(actualWires, append([]byte(nil), recorder.Body.Bytes()...))
		var response executionAdmissionResponse
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
		require.Equal(t, 1, response.Schema)
		require.Equal(t, srv.EngineInstanceID(), response.EngineInstanceID)
		require.NotNil(t, response.Total)
		require.Equal(t, limit, *response.Total)
		require.Nil(t, response.Holder)
		if limit >= 4 {
			require.Equal(t, "ready", response.State)
			require.Equal(t, 1, response.ReservedShort)
		} else {
			require.Equal(t, "unsupported", response.State)
			require.Zero(t, response.ReservedShort)
		}
		require.Empty(t, srv.daggerSessions)
		require.Nil(t, srv.newSessionGRPC)
		recorder = httptest.NewRecorder()
		srv.ServeHTTPToNewSession(recorder, httptest.NewRequest(http.MethodGet, "/execution-admission", nil))
		require.Equal(t, http.StatusInternalServerError, recorder.Code)
		require.Contains(t, recorder.Body.String(), "failed to get client metadata")
		require.Nil(t, srv.newSessionGRPC)
	}
	for i, body := range actualWires {
		t.Run(fmt.Sprintf("known-owner-%d", i), func(t *testing.T) {
			t.Logf("actual native main-listener wire: %s", body)
			var wire map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(body, &wire))
			require.Contains(t, wire, "quarantineCount")
			var count *int
			require.NoError(t, json.Unmarshal(wire["quarantineCount"], &count))
			require.NotNil(t, count)
			require.Zero(t, *count)
		})
	}
	admission, err := newExecutionParallelism(8)
	require.NoError(t, err)
	replacement := &Server{engineInstanceID: "distinct replacement engine instance", engineUtilOpts: &engineutil.Opts{ParallelismSem: admission}}
	recorder := httptest.NewRecorder()
	replacement.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/execution-admission", nil))
	var wire map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &wire))
	require.NotEqual(t, json.RawMessage(`"actual engine instance"`), wire["engineInstanceID"])
	require.Contains(t, wire, "quarantineCount")
	var count *int
	require.NoError(t, json.Unmarshal(wire["quarantineCount"], &count))
	require.NotNil(t, count)
	require.Zero(t, *count)
}

func TestShortExecutionCapacityHTTPUnavailableAndBounded(t *testing.T) {
	srv := &Server{engineInstanceID: "actual engine instance"}
	recorder := httptest.NewRecorder()
	srv.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/execution-admission", nil))
	var response executionAdmissionResponse
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	require.Equal(t, "unavailable", response.State)
	require.Nil(t, response.Total, "an unknown owner must not invent a configured total")
	require.Equal(t, srv.EngineInstanceID(), response.EngineInstanceID)
	require.Nil(t, response.Holder)
	var unknown map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &unknown))
	if count, exists := unknown["quarantineCount"]; exists {
		require.JSONEq(t, "null", string(count), "unknown owner must not fabricate a zero quarantine count")
	}
	srv.engineInstanceID = strings.Repeat("instance", 4096)
	recorder = httptest.NewRecorder()
	srv.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/execution-admission", nil))
	require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
	require.LessOrEqual(t, recorder.Body.Len(), 4096)
	require.Equal(t, "no-store", recorder.Header().Get("Cache-Control"))
}

func TestShortExecutionCapacityHTTPKeepsOtherRequestsOnExistingPath(t *testing.T) {
	for _, request := range []struct{ method, path string }{
		{http.MethodPost, "/execution-admission"},
		{http.MethodHead, "/execution-admission"},
		{http.MethodGet, "/execution-admission?reset=true"},
		{http.MethodGet, "/execution-admission/"},
		{http.MethodGet, "/query"},
	} {
		srv := &Server{engineInstanceID: "actual engine instance"}
		recorder := httptest.NewRecorder()
		srv.ServeHTTP(recorder, httptest.NewRequest(request.method, request.path, nil))
		require.Equal(t, http.StatusInternalServerError, recorder.Code)
		require.Contains(t, recorder.Body.String(), "failed to get client metadata")
		require.Empty(t, srv.daggerSessions)
		require.Nil(t, srv.newSessionGRPC)
	}
}

func TestShortExecutionCapacityHTTPHolderProjectionAndBounds(t *testing.T) {
	for _, state := range []string{"draining", "quarantined"} {
		total := 8
		detail := strings.Repeat("\x00", 2048) + "\xff"
		response := executionAdmissionResponse{
			Schema: 1, EngineInstanceID: "actual engine instance",
			ShortExecutionCapacity: engineutil.ShortExecutionCapacity{
				Total: &total, ReservedShort: 1, State: state,
				Holder: &engineutil.ShortExecutionHolder{ExecID: "actual exec", SessionID: "actual session", Cause: "named cause", Detail: detail},
			},
		}
		recorder := httptest.NewRecorder()
		response.writeTo(recorder)
		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "no-store", recorder.Header().Get("Cache-Control"))
		require.Equal(t, "application/json", recorder.Header().Get("Content-Type"))
		require.LessOrEqual(t, recorder.Body.Len(), 4096)
		var decoded executionAdmissionResponse
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &decoded))
		require.Equal(t, state, decoded.State)
		require.Equal(t, response.EngineInstanceID, decoded.EngineInstanceID)
		require.NotNil(t, decoded.Holder)
		require.Equal(t, response.Holder.ExecID, decoded.Holder.ExecID)
		require.Equal(t, response.Holder.SessionID, decoded.Holder.SessionID)
		require.Equal(t, response.Holder.Cause, decoded.Holder.Cause)
		require.LessOrEqual(t, len(decoded.Holder.Detail), 1024)
		require.True(t, utf8.ValidString(decoded.Holder.Detail))
		require.Equal(t, detail, response.Holder.Detail, "emission mutated its source projection")
	}
}
