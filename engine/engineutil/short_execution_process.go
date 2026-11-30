package engineutil

import (
	"context"
	"errors"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/dagger/dagger/internal/buildkit/util/bklog"
)

func shortRuncProcessHandle(ctx context.Context, killer procKiller, grant *executionGrant) (*procHandle, context.Context) {
	runcCtx, cancel := context.WithCancelCause(context.Background())
	p := &procHandle{
		ready:       make(chan struct{}),
		ended:       make(chan struct{}),
		watcherDone: make(chan struct{}),
		shutdown:    cancel,
		killer:      killer,
	}
	runcCtx = bklog.WithLogger(runcCtx, bklog.G(ctx))

	go func() {
		defer close(p.watcherDone)
		select {
		case <-p.ended:
			return
		case <-p.ready:
		}
		for {
			select {
			case <-ctx.Done():
				killCtx, cancelKill := context.WithTimeoutCause(context.Background(), 7*time.Second, context.DeadlineExceeded)
				err := p.killer.Kill(killCtx)
				killTimedOut := killCtx.Err() != nil
				cancelKill()
				if err != nil {
					if strings.Contains(err.Error(), "container not running") {
						bklog.G(ctx).Debug("container already dead, stopping kill loop")
						cancel(context.Cause(ctx))
						return
					}
					if !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
						grant.uncertain(err)
					}
					if killTimedOut {
						cancel(context.Cause(ctx))
						return
					}
				}
				select {
				case <-time.After(50 * time.Millisecond):
				case <-p.ended:
					return
				}
			case <-p.ended:
				return
			}
		}
	}()

	return p, runcCtx
}
