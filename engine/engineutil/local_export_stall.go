package engineutil

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/dagger/dagger/internal/buildkit/session/filesync"
)

// ErrExportStalled reports a live export whose client made no progress for
// exportStallTimeout. It bounds silence, never the total export duration.
var ErrExportStalled = errors.New("export made no progress")

var exportStallTimeout = 10 * time.Minute

// stallBudget cancels its context once no message has completed in either
// direction for the whole timeout.
type stallBudget struct {
	timeout time.Duration
	last    atomic.Int64
	timer   *time.Timer
	cancel  context.CancelCauseFunc
	stopped atomic.Bool
}

func withStallBudget(ctx context.Context, timeout time.Duration) (context.Context, *stallBudget) {
	ctx, cancel := context.WithCancelCause(ctx)
	b := &stallBudget{timeout: timeout, cancel: cancel}
	b.progressed()
	b.timer = time.AfterFunc(timeout, b.check)
	return ctx, b
}

func (b *stallBudget) progressed() { b.last.Store(time.Now().UnixNano()) }

func (b *stallBudget) check() {
	if b.stopped.Load() {
		return
	}
	idle := time.Since(time.Unix(0, b.last.Load()))
	if idle < b.timeout {
		b.timer.Reset(b.timeout - idle)
		return
	}
	b.cancel(ErrExportStalled)
}

func (b *stallBudget) stop() {
	b.stopped.Store(true)
	b.timer.Stop()
	b.cancel(nil)
}

type progressStream struct {
	filesync.FileSend_DiffCopyClient
	budget *stallBudget
}

func (s progressStream) SendMsg(m any) error {
	err := s.FileSend_DiffCopyClient.SendMsg(m)
	if err == nil {
		s.budget.progressed()
	}
	return err
}

func (s progressStream) RecvMsg(m any) error {
	err := s.FileSend_DiffCopyClient.RecvMsg(m)
	if err == nil {
		s.budget.progressed()
	}
	return err
}
