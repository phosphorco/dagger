package server

import (
	"encoding/json"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/dagger/dagger/engine/engineutil"
)

type executionAdmissionResponse struct {
	Schema           int    `json:"schema"`
	EngineInstanceID string `json:"engineInstanceID"`
	engineutil.ShortExecutionCapacity
}

func (srv *Server) serveExecutionAdmission(w http.ResponseWriter) {
	response := executionAdmissionResponse{
		Schema: 1, EngineInstanceID: srv.EngineInstanceID(),
		ShortExecutionCapacity: engineutil.ShortExecutionCapacity{State: "unavailable"},
	}
	if srv.engineUtilOpts != nil {
		response.ShortExecutionCapacity = srv.engineUtilOpts.ParallelismSem.ShortCapacity()
	}
	response.writeTo(w)
}

func (response executionAdmissionResponse) writeTo(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	if response.Holder != nil {
		holder := *response.Holder
		response.Holder = &holder
		if len(response.Holder.Detail) > 1024 {
			response.Holder.Detail = response.Holder.Detail[:1024]
		}
		response.Holder.Detail = strings.ToValidUTF8(response.Holder.Detail, "\uFFFD")
		for len(response.Holder.Detail) > 1024 {
			_, size := utf8.DecodeLastRuneInString(response.Holder.Detail)
			response.Holder.Detail = response.Holder.Detail[:len(response.Holder.Detail)-size]
		}
	}
	for {
		body, err := json.Marshal(response)
		if err != nil {
			http.Error(w, "execution admission snapshot is unavailable", http.StatusServiceUnavailable)
			return
		}
		if len(body) <= 4096 {
			_, _ = w.Write(body)
			return
		}
		if response.Holder == nil || response.Holder.Detail == "" {
			http.Error(w, "execution admission snapshot exceeds response bound", http.StatusServiceUnavailable)
			return
		}
		_, size := utf8.DecodeLastRuneInString(response.Holder.Detail)
		response.Holder.Detail = response.Holder.Detail[:len(response.Holder.Detail)-size]
	}
}
