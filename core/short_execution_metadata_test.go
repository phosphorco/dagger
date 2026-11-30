package core

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/dagger/dagger/engine/engineutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestShortExecutionOmittedMetadataRetainsSerialization(t *testing.T) {
	opts, err := json.Marshal(ContainerExecOpts{})
	require.NoError(t, err)
	require.NotContains(t, string(opts), "ShortExecutionTimeoutMs")
	metadata, err := json.Marshal(engineutil.ExecutionMetadata{})
	require.NoError(t, err)
	require.NotContains(t, string(metadata), "ShortExecutionTimeoutMs")
	value := 1
	opts, err = json.Marshal(ContainerExecOpts{ShortExecutionTimeoutMs: &value})
	require.NoError(t, err)
	require.Contains(t, string(opts), `"ShortExecutionTimeoutMs":1`)
	metadata, err = json.Marshal(engineutil.ExecutionMetadata{ShortExecutionTimeoutMs: value})
	require.NoError(t, err)
	require.Contains(t, string(metadata), `"ShortExecutionTimeoutMs":1`)
}

func TestShortExecutionFaultIsNotProjectedAsAProgramExitResult(t *testing.T) {
	fault := &engineutil.ExecutionAdmissionError{ExecutionID: "expired leaf", SessionID: "owning session", AllowanceMs: 1, Err: context.DeadlineExceeded}
	require.NotPanics(t, func() {
		result, projected, err := execErrorFromMetaRef(t.Context(), nil, trace.SpanContext{}, fault, nil, unreadableMemoryMeta{})
		require.NoError(t, err)
		require.False(t, projected)
		require.Nil(t, result)
	}, "a protected execution infrastructure fault attempted to read program-exit metadata")
	require.Panics(t, func() {
		_, _, _ = execErrorFromMetaRef(t.Context(), nil, trace.SpanContext{}, errors.New("ordinary process failure"), nil, unreadableMemoryMeta{})
	})
}
