package engineutil

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/dagger/dagger/internal/buildkit/util/bklog"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/semaphore"
)

const MaxShortExecutionTimeoutMs = 30_000

func ShortExecutionAllowance(milliseconds int) (time.Duration, error) {
	if milliseconds <= 0 || milliseconds > MaxShortExecutionTimeoutMs {
		return 0, fmt.Errorf("shortExecutionTimeoutMs must be between 1 and %d", MaxShortExecutionTimeoutMs)
	}
	return time.Duration(milliseconds) * time.Millisecond, nil
}

// minProtectedShortLimit is the smallest slot limit that keeps one slot for
// declared short executions; ordinary work shares the remaining limit-1.
const minProtectedShortLimit = 4

func protectsShort(limit int) bool { return limit >= minProtectedShortLimit }

// The weighted capability remains the legacy policy below
// minProtectedShortLimit. Larger limits use the two shares owned under mu.
type ExecutionAdmission struct {
	*semaphore.Weighted
	limit     int
	mu        sync.Mutex
	ordinary  admissionShare
	protected admissionShare
	holder    *executionGrant
}

type admissionShare struct {
	limit    int
	active   int
	sessions []*admissionSession
}

type admissionSession struct {
	id      string
	waiters []*admissionWaiter
}

type admissionWaiter struct {
	ctx       context.Context
	execution string
	session   string
	allowance time.Duration
	span      trace.Span
	ready     chan struct{}
	grant     *executionGrant
	err       error
}

type shortExecutionGrantKey struct{}

type executionGrant struct {
	owner       *ExecutionAdmission
	share       *admissionShare
	ctx         context.Context
	cancel      context.CancelCauseFunc
	timer       *time.Timer
	execution   string
	session     string
	allowance   time.Duration
	span        trace.Span
	finished    bool
	deadline    time.Time
	expired     bool
	uncertainty error
}

type ShortExecutionCapacity struct {
	QuarantineCount *int                  `json:"quarantineCount"`
	Total           *int                  `json:"total"`
	ReservedShort   int                   `json:"reservedShort"`
	State           string                `json:"state"`
	Holder          *ShortExecutionHolder `json:"holder"`
}

type ShortExecutionHolder struct {
	ExecID    string `json:"execID"`
	SessionID string `json:"sessionID"`
	Cause     string `json:"cause"`
	Detail    string `json:"detail"`
}

func (a *ExecutionAdmission) ShortCapacity() ShortExecutionCapacity {
	if a == nil {
		return ShortExecutionCapacity{State: "unsupported", Total: new(int), QuarantineCount: new(int)}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	total, count := a.limit, 0
	result := ShortExecutionCapacity{State: "unsupported", Total: &total, QuarantineCount: &count}
	if !protectsShort(a.limit) {
		return result
	}
	result.State, result.ReservedShort = "ready", 1
	if a.holder != nil {
		switch {
		case a.holder.uncertainty != nil:
			count = 1
			result.State = "quarantined"
			result.Holder = &ShortExecutionHolder{ExecID: a.holder.execution, SessionID: a.holder.session, Cause: "ShortExecutionTerminationUncertain", Detail: "execution termination or resource cleanup could not be confirmed; see engine execution evidence"}
		case a.holder.expired || !time.Now().Before(a.holder.deadline):
			result.State = "draining"
			result.Holder = &ShortExecutionHolder{ExecID: a.holder.execution, SessionID: a.holder.session, Cause: "ShortExecutionReclamationPending", Detail: "short execution allowance expired; termination and cleanup remain pending"}
		}
	}
	return result
}

func NewExecutionAdmission(limit int) (*ExecutionAdmission, error) {
	if limit < 0 {
		return nil, fmt.Errorf("OCI max-parallelism must be nonnegative")
	}
	if limit == 0 {
		return nil, nil
	}
	return &ExecutionAdmission{Weighted: semaphore.NewWeighted(int64(limit)), limit: limit, ordinary: admissionShare{limit: limit - 1}, protected: admissionShare{limit: 1}}, nil
}

func (a *ExecutionAdmission) acquire(ctx context.Context, execution, session string, allowance time.Duration) (*executionGrant, error) {
	limit := 0
	if a != nil {
		limit = a.limit
	}
	span := trace.SpanFromContext(ctx)
	class, policy, shareLimit, reserved := "ordinary", "legacy-weighted", limit, 0
	if protectsShort(limit) {
		policy, shareLimit, reserved = "protected-short-v1", limit-1, 1
	}
	if allowance > 0 {
		class, shareLimit = "declared-short", reserved
	}
	span.SetAttributes(
		attribute.Int("dagger.io/execution.admission.limit", limit),
		attribute.Int("dagger.io/execution.admission.share_limit", shareLimit),
		attribute.Int("dagger.io/execution.admission.reserved_short", reserved),
		attribute.String("dagger.io/execution.admission.exec", execution),
		attribute.String("dagger.io/execution.admission.session", session),
		attribute.String("dagger.io/execution.admission.class", class),
		attribute.String("dagger.io/execution.admission.policy", policy),
		attribute.Int64("dagger.io/execution.admission.allowance_ms", allowance.Milliseconds()),
	)
	if allowance > 0 && !protectsShort(limit) {
		span.AddEvent("exec.admission.refused")
		return nil, &ExecutionAdmissionError{ExecutionID: execution, SessionID: session, AllowanceMs: int(allowance.Milliseconds()), Cause: "ShortExecutionUnsupported", Err: fmt.Errorf("protected short executions require at least four configured slots, not %d", limit)}
	}
	started := time.Now()
	span.AddEvent("exec.admission.queued")
	if !protectsShort(limit) {
		if err := a.Weighted.Acquire(ctx, 1); err != nil {
			span.AddEvent("exec.admission.cancelled")
			return nil, err
		}
		span.SetAttributes(attribute.Int64("dagger.io/execution.admission.wait_ns", time.Since(started).Nanoseconds()))
		span.AddEvent("exec.admission.acquired")
		return &executionGrant{owner: a, ctx: ctx, execution: execution, session: session, span: span}, nil
	}
	waiter := &admissionWaiter{ctx: ctx, execution: execution, session: session, allowance: allowance, span: span, ready: make(chan struct{})}
	share := &a.ordinary
	if allowance > 0 {
		share = &a.protected
	}
	a.mu.Lock()
	if err := ctx.Err(); err != nil {
		a.mu.Unlock()
		span.AddEvent("exec.admission.cancelled")
		return nil, err
	}
	if allowance > 0 {
		if err := a.blockedLocked(); err != nil {
			span.AddEvent("exec.admission.refused")
			a.mu.Unlock()
			return nil, err
		}
	}
	share.enqueue(waiter)
	a.dispatchLocked(share)
	a.mu.Unlock()
	select {
	case <-waiter.ready:
		if waiter.err != nil {
			if ctx.Err() != nil {
				span.AddEvent("exec.admission.cancelled")
			}
			return nil, waiter.err
		}
		if err := ctx.Err(); err != nil {
			waiter.grant.finish(nil)
			span.AddEvent("exec.admission.cancelled")
			return nil, err
		}
		span.SetAttributes(attribute.Int64("dagger.io/execution.admission.wait_ns", time.Since(started).Nanoseconds()))
		return waiter.grant, nil
	case <-ctx.Done():
		a.mu.Lock()
		share.remove(waiter)
		grant := waiter.grant
		a.mu.Unlock()
		if grant != nil {
			grant.finish(nil)
		}
		span.AddEvent("exec.admission.cancelled")
		return nil, ctx.Err()
	}
}

func (s *admissionShare) enqueue(waiter *admissionWaiter) {
	for _, session := range s.sessions {
		if session.id == waiter.session {
			session.waiters = append(session.waiters, waiter)
			return
		}
	}
	s.sessions = append(s.sessions, &admissionSession{id: waiter.session, waiters: []*admissionWaiter{waiter}})
}

func (s *admissionShare) remove(waiter *admissionWaiter) {
	for i, session := range s.sessions {
		for j, current := range session.waiters {
			if current != waiter {
				continue
			}
			session.waiters = slices.Delete(session.waiters, j, j+1)
			if len(session.waiters) == 0 {
				s.sessions = slices.Delete(s.sessions, i, i+1)
			}
			return
		}
	}
}

func (s *admissionShare) next() *admissionWaiter {
	if len(s.sessions) == 0 {
		return nil
	}
	session := s.sessions[0]
	waiter := session.waiters[0]
	session.waiters[0] = nil
	session.waiters = session.waiters[1:]
	if len(session.waiters) == 0 {
		s.sessions[0] = nil
		s.sessions = s.sessions[1:]
		if len(s.sessions) == 0 {
			s.sessions = nil
		}
	}
	return waiter
}

func (s *admissionShare) rotate(session string) {
	if len(s.sessions) < 2 || s.sessions[0].id != session {
		return
	}
	first := s.sessions[0]
	copy(s.sessions, s.sessions[1:])
	s.sessions[len(s.sessions)-1] = first
}

func (a *ExecutionAdmission) dispatchLocked(share *admissionShare) {
	for share.active < share.limit {
		waiter := share.next()
		if waiter == nil {
			return
		}
		if err := waiter.ctx.Err(); err != nil {
			waiter.err = err
			close(waiter.ready)
			continue
		}
		grant := &executionGrant{owner: a, share: share, ctx: waiter.ctx, execution: waiter.execution, session: waiter.session, allowance: waiter.allowance, span: waiter.span}
		share.active++
		if grant.allowance > 0 {
			grant.ctx, grant.cancel = context.WithCancelCause(waiter.ctx)
			grant.ctx = context.WithValue(grant.ctx, shortExecutionGrantKey{}, grant)
			a.holder = grant
			grant.deadline = time.Now().Add(grant.allowance)
			grant.timer = time.AfterFunc(time.Until(grant.deadline), grant.expire)
		}
		waiter.grant = grant
		share.rotate(waiter.session)
		waiter.span.AddEvent("exec.admission.acquired")
		close(waiter.ready)
	}
}

func shortExecutionGrant(ctx context.Context) *executionGrant {
	grant, _ := ctx.Value(shortExecutionGrantKey{}).(*executionGrant)
	return grant
}

func (g *executionGrant) fault(cause string, err error) *ExecutionAdmissionError {
	return &ExecutionAdmissionError{ExecutionID: g.execution, SessionID: g.session, AllowanceMs: int(g.allowance.Milliseconds()), Cause: cause, Err: err}
}

func (a *ExecutionAdmission) blockedLocked() error {
	if a.holder == nil {
		return nil
	}
	if a.holder.uncertainty != nil {
		return a.holder.fault("ShortExecutionTerminationUncertain", fmt.Errorf("protected capacity quarantined: %w", a.holder.uncertainty))
	}
	if a.holder.expired || !time.Now().Before(a.holder.deadline) {
		return a.holder.fault("ShortExecutionReclamationPending", errors.New("protected execution reclamation remains pending"))
	}
	return nil
}

func (a *ExecutionAdmission) refuseProtectedLocked() {
	err := a.blockedLocked()
	for waiter := a.protected.next(); waiter != nil; waiter = a.protected.next() {
		waiter.err = err
		waiter.span.AddEvent("exec.admission.refused")
		close(waiter.ready)
	}
}

func (g *executionGrant) expire() {
	a := g.owner
	a.mu.Lock()
	if g.finished || g.expired {
		a.mu.Unlock()
		return
	}
	g.expired = true
	a.refuseProtectedLocked()
	if g.uncertainty == nil {
		g.span.AddEvent("exec.admission.draining")
	}
	a.mu.Unlock()
	g.cancel(g.fault("ShortExecutionAllowanceExceeded", fmt.Errorf("short execution allowance exhausted: %w", context.DeadlineExceeded)))
}

func (g *executionGrant) check() error {
	if g.ctx.Err() != nil {
		return context.Cause(g.ctx)
	}
	if !time.Now().Before(g.deadline) {
		g.expire()
		return g.fault("ShortExecutionAllowanceExceeded", fmt.Errorf("short execution allowance exhausted: %w", context.DeadlineExceeded))
	}
	return nil
}

func (g *executionGrant) uncertain(err error) {
	a := g.owner
	a.mu.Lock()
	if g.finished || g.uncertainty != nil {
		a.mu.Unlock()
		return
	}
	g.uncertainty = err
	a.refuseProtectedLocked()
	a.mu.Unlock()
	g.cancel(g.fault("ShortExecutionTerminationUncertain", err))
	g.logQuarantine(err)
}

func (g *executionGrant) logQuarantine(err error) {
	g.span.AddEvent("exec.admission.quarantined")
	bklog.G(g.ctx).WithFields(logrus.Fields{"execID": g.execution, "sessionID": g.session, "cause": "ShortExecutionTerminationUncertain"}).WithError(err).Error("short execution capacity quarantined")
}

func (g *executionGrant) finish(result error) error {
	a := g.owner
	if g.share == nil {
		a.Weighted.Release(1)
		g.span.AddEvent("exec.admission.released")
		return result
	}
	a.mu.Lock()
	if g.finished {
		a.mu.Unlock()
		return result
	}
	if g.allowance > 0 && !time.Now().Before(g.deadline) {
		g.expired = true
	}
	g.finished = true
	if g.allowance > 0 && g.uncertainty != nil {
		a.refuseProtectedLocked()
		result = g.fault("ShortExecutionTerminationUncertain", errors.Join(result, g.uncertainty))
	} else {
		if g.allowance > 0 {
			if g.expired {
				result = g.fault("ShortExecutionAllowanceExceeded", errors.Join(result, fmt.Errorf("short execution allowance exhausted: %w", context.DeadlineExceeded)))
			} else if g.ctx.Err() != nil {
				result = g.fault("ShortExecutionCancelled", errors.Join(result, context.Cause(g.ctx)))
			}
			g.timer.Stop()
			a.holder = nil
		}
		g.share.active--
		a.dispatchLocked(g.share)
	}
	a.mu.Unlock()
	if g.cancel != nil {
		g.cancel(context.Canceled)
	}
	if g.uncertainty == nil {
		g.span.AddEvent("exec.admission.released")
	}
	return result
}
