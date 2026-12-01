package engineutil

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	runc "github.com/containerd/go-runc"
	"github.com/dagger/dagger/internal/buildkit/executor"
	"github.com/dagger/dagger/internal/buildkit/util/bklog"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func declaredShortState(id, session string) *execState {
	state := admissionState(id)
	state.sessionID = session
	state.execMD = &ExecutionMetadata{ShortExecutionTimeoutMs: 100}
	return state
}

func requireSnapshotQuarantineCount(t *testing.T, capacity ShortExecutionCapacity, expected int) {
	t.Helper()
	encoded, err := json.Marshal(capacity)
	require.NoError(t, err)
	t.Logf("actual native admission snapshot: %s", encoded)
	var wire map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &wire))
	require.Contains(t, wire, "quarantineCount", "known owner must report its actual quarantine count")
	var count *int
	require.NoError(t, json.Unmarshal(wire["quarantineCount"], &count))
	require.NotNil(t, count, "known owner count cannot be unknown")
	require.Equal(t, expected, *count)
}

func launchAdmissionLeaf(t *testing.T, client *Client, state *execState, entered chan<- string, release <-chan struct{}) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- client.run(t.Context(), state, namedSetupFunc{"controlled process", func(ctx context.Context, state *execState) error {
			entered <- state.id
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}})
	}()
	return done
}

func TestShortExecutionReservedCapacityCannotBeBorrowed(t *testing.T) {
	for _, limit := range []int{4, 8, 16} {
		t.Run(fmt.Sprintf("%d slots", limit), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first, second := admissionClients(t, int64(limit))
				entered := make(chan string, 2*limit)
				release := make(chan struct{})
				defer close(release)
				for i := range limit - 1 {
					launchAdmissionLeaf(t, first, admissionState(fmt.Sprintf("ordinary holder %d", i)), entered, release)
					<-entered
				}
				launchAdmissionLeaf(t, first, admissionState("last ordinary"), entered, release)
				synctest.Wait()
				select {
				case id := <-entered:
					t.Fatalf("ordinary work borrowed protected capacity: %s", id)
				default:
				}
				launchAdmissionLeaf(t, second, declaredShortState("short report", "other session"), entered, release)
				select {
				case id := <-entered:
					require.Equal(t, "short report", id)
				case <-time.After(time.Second):
					t.Fatal("short report remained behind another session's ordinary holders")
				}
				synctest.Wait()
				select {
				case id := <-entered:
					t.Fatalf("execution total exceeded %d: %s", limit, id)
				default:
				}
			})
		})
	}
}

func TestShortExecutionOrdinarySessionsReceiveFairFutureTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := admissionClients(t, 8)
		entered := make(chan string, 32)
		holders := make(chan struct{})
		pending := make(chan struct{})
		short := make(chan struct{})
		defer close(holders)
		defer close(pending)
		defer close(short)
		for i := range 7 {
			launchAdmissionLeaf(t, first, admissionState(fmt.Sprintf("ordinary holder %d", i)), entered, holders)
			<-entered
		}
		launchAdmissionLeaf(t, first, declaredShortState("reserved holder", "short owner"), entered, short)
		<-entered
		for _, id := range []string{"A first", "A second"} {
			state := admissionState(id)
			state.sessionID = "A"
			launchAdmissionLeaf(t, first, state, entered, pending)
			synctest.Wait()
		}
		state := admissionState("B first")
		state.sessionID = "B"
		launchAdmissionLeaf(t, second, state, entered, pending)
		synctest.Wait()
		holders <- struct{}{}
		require.Equal(t, "A first", <-entered)
		holders <- struct{}{}
		require.Equal(t, "B first", <-entered, "one session's backlog consumed the next session's fair turn")
		holders <- struct{}{}
		require.Equal(t, "A second", <-entered, "FIFO within session A changed")
	})
}

func TestShortExecutionDemandDoesNotConsumeOrdinaryShare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := admissionClients(t, 8)
		entered := make(chan string, 32)
		release := make(chan struct{})
		defer close(release)
		launchAdmissionLeaf(t, first, declaredShortState("short holder", "short owner"), entered, release)
		<-entered
		for i := range 8 {
			launchAdmissionLeaf(t, first, declaredShortState(fmt.Sprintf("queued short %d", i), "short owner"), entered, release)
			synctest.Wait()
		}
		launchAdmissionLeaf(t, second, admissionState("ordinary report consumer"), entered, release)
		select {
		case id := <-entered:
			require.Equal(t, "ordinary report consumer", id)
		case <-time.After(time.Second):
			t.Fatal("sustained short demand starved the ordinary share")
		}
	})
}

func TestShortExecutionAllowanceCancelsActiveLifetimeBeforeCleanupRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, observer := admissionClients(t, 8)
		state := declaredShortState("overrunning short", "short owner")
		started := make(chan struct{})
		stopped := make(chan struct{})
		cleanupEntered := make(chan struct{})
		releaseCleanup := make(chan struct{})
		releaseProcess := make(chan struct{})
		defer close(releaseCleanup)
		defer close(releaseProcess)
		state.cleanups.Add("controlled process cleanup", func() error {
			close(cleanupEntered)
			<-releaseCleanup
			return nil
		})
		done := make(chan error, 1)
		go func() {
			done <- client.run(t.Context(), state, namedSetupFunc{"controlled process", func(ctx context.Context, _ *execState) error {
				close(started)
				select {
				case <-ctx.Done():
					close(stopped)
					return context.Cause(ctx)
				case <-releaseProcess:
					return nil
				}
			}})
		}()
		<-started
		var pendingRan atomic.Bool
		pending := make(chan error, 1)
		go func() {
			pending <- observer.run(t.Context(), declaredShortState("already queued protected request", "queued session"), namedSetupFunc{"must refuse at draining", func(context.Context, *execState) error {
				pendingRan.Store(true)
				return nil
			}})
		}()
		synctest.Wait()
		select {
		case err := <-pending:
			t.Fatalf("protected waiter did not remain queued behind its active owner: %v", err)
		default:
		}
		select {
		case <-stopped:
		case <-time.After(time.Second):
			t.Fatal("admitted short execution ignored its engine allowance")
		}
		<-cleanupEntered
		select {
		case err := <-pending:
			require.ErrorContains(t, err, "ShortExecutionReclamationPending")
			require.False(t, pendingRan.Load())
		case <-time.After(time.Second):
			t.Fatal("allowance expiry left a protected waiter silently queued behind cleanup")
		}
		select {
		case err := <-done:
			t.Fatalf("short permit owner returned before cleanup: %v", err)
		default:
		}
		capacity := observer.ParallelismSem.ShortCapacity()
		require.Equal(t, "draining", capacity.State)
		requireSnapshotQuarantineCount(t, capacity, 0)
		require.NotNil(t, capacity.Holder)
		require.Equal(t, state.id, capacity.Holder.ExecID)
		require.Equal(t, state.sessionID, capacity.Holder.SessionID)
		require.Equal(t, "ShortExecutionReclamationPending", capacity.Holder.Cause)
		var launched bool
		err := observer.run(t.Context(), declaredShortState("later protected request", "other session"), namedSetupFunc{"must refuse while draining", func(context.Context, *execState) error {
			launched = true
			return nil
		}})
		require.ErrorContains(t, err, "ShortExecutionReclamationPending")
		require.ErrorContains(t, err, state.id)
		require.False(t, launched)
		requireSnapshotQuarantineCount(t, observer.ParallelismSem.ShortCapacity(), 0)
		releaseCleanup <- struct{}{}
		require.ErrorContains(t, <-done, "short execution allowance")
		capacity = observer.ParallelismSem.ShortCapacity()
		require.Equal(t, "ready", capacity.State)
		requireSnapshotQuarantineCount(t, capacity, 0)
		require.Nil(t, capacity.Holder)
		require.NoError(t, observer.run(t.Context(), declaredShortState("after successful cleanup", "other session"), namedSetupFunc{"run after release", func(context.Context, *execState) error { return nil }}))
	})
}

func TestShortExecutionCleanupFailureQuarantinesProtectedCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger, recorded := logtest.NewNullLogger()
		ctx := bklog.WithLogger(t.Context(), logrus.NewEntry(logger))
		first, second := admissionClients(t, 8)
		state := declaredShortState("uncertain short termination", "short owner")
		cause := errors.New("controlled termination remains uncertain; token=fixture-secret; argv=fixture-command")
		state.cleanups.Add("termination evidence", func() error { return cause })
		err := first.run(ctx, state, namedSetupFunc{"completed body", func(context.Context, *execState) error { return nil }})
		require.ErrorIs(t, err, cause)
		var fault *ExecutionAdmissionError
		require.ErrorAs(t, err, &fault)
		var ran atomic.Bool
		err = second.run(ctx, declaredShortState("later short", "other session"), namedSetupFunc{"must not start", func(context.Context, *execState) error {
			ran.Store(true)
			return nil
		}})
		require.ErrorContains(t, err, "quarantined")
		require.ErrorContains(t, err, "uncertain short termination")
		require.False(t, ran.Load(), "protected capacity was released after uncertain cleanup")
		capacity := first.ParallelismSem.ShortCapacity()
		require.Equal(t, "quarantined", capacity.State)
		requireSnapshotQuarantineCount(t, capacity, 1)
		require.NotNil(t, capacity.Total)
		require.Equal(t, 8, *capacity.Total)
		require.Equal(t, 1, capacity.ReservedShort)
		require.NotNil(t, capacity.Holder)
		require.Equal(t, state.id, capacity.Holder.ExecID)
		require.Equal(t, state.sessionID, capacity.Holder.SessionID)
		require.Equal(t, "ShortExecutionTerminationUncertain", capacity.Holder.Cause)
		require.Contains(t, capacity.Holder.Detail, "cleanup")
		require.NotContains(t, capacity.Holder.Detail, "fixture-secret")
		require.NotContains(t, capacity.Holder.Detail, "fixture-command")
		capacity.Holder.ExecID = "mutated snapshot"
		require.Equal(t, state.id, first.ParallelismSem.ShortCapacity().Holder.ExecID)
		*capacity.Total = 99
		require.Equal(t, 8, *first.ParallelismSem.ShortCapacity().Total)
		*capacity.QuarantineCount = 99
		requireSnapshotQuarantineCount(t, first.ParallelismSem.ShortCapacity(), 1)
		var transitions int
		for _, entry := range recorded.AllEntries() {
			if entry.Message == "short execution capacity quarantined" {
				transitions++
				require.Equal(t, state.id, entry.Data["execID"])
				require.Equal(t, state.sessionID, entry.Data["sessionID"])
				require.Equal(t, "ShortExecutionTerminationUncertain", entry.Data["cause"])
				underlying, ok := entry.Data["error"].(error)
				require.True(t, ok)
				require.ErrorIs(t, underlying, cause)
			}
		}
		require.Equal(t, 1, transitions, "reads and later refusals must not repeat the quarantine transition")
		require.NoError(t, second.run(t.Context(), admissionState("ordinary after protected quarantine"), namedSetupFunc{"ordinary", func(context.Context, *execState) error { return nil }}))
		requireSnapshotQuarantineCount(t, first.ParallelismSem.ShortCapacity(), 1)
		err = second.run(ctx, declaredShortState("repeated protected refusal", "other session"), namedSetupFunc{"must stay quarantined", func(context.Context, *execState) error { t.Fatal("borrowed quarantined capacity"); return nil }})
		require.ErrorContains(t, err, "quarantined")
		requireSnapshotQuarantineCount(t, first.ParallelismSem.ShortCapacity(), 1)
		fresh, _ := admissionClients(t, 8)
		requireSnapshotQuarantineCount(t, fresh.ParallelismSem.ShortCapacity(), 0)
	})
}

func TestShortExecutionDeclaredAllowanceValidation(t *testing.T) {
	for _, milliseconds := range []int{0, -1, MaxShortExecutionTimeoutMs + 1} {
		_, err := ShortExecutionAllowance(milliseconds)
		require.Error(t, err)
	}
	for _, milliseconds := range []int{1, MaxShortExecutionTimeoutMs} {
		allowance, err := ShortExecutionAllowance(milliseconds)
		require.NoError(t, err)
		require.Equal(t, time.Duration(milliseconds)*time.Millisecond, allowance)
	}
}

func TestShortExecutionCAHelperFailureCannotBeSwallowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := admissionClients(t, 8)
		state := declaredShortState("admitted parent", "parent session")
		cause := errors.New("controlled CA helper cleanup uncertainty")
		var launched bool
		err := first.run(t.Context(), state,
			namedSetupFunc{"CA installation fallback", func(ctx context.Context, _ *execState) error {
				helper := admissionState("CA helper")
				helper.startedCh = make(chan struct{})
				helper.cleanups.Add("helper cleanup", func() error { return cause })
				helperErr := first.run(ctx, helper, namedSetupFunc{"helper process", func(context.Context, *execState) error { return nil }})
				require.ErrorIs(t, helperErr, cause)
				return nil
			}},
			namedSetupFunc{"main process must not start", func(context.Context, *execState) error { launched = true; return nil }},
		)
		var fault *ExecutionAdmissionError
		require.ErrorAs(t, err, &fault)
		require.ErrorIs(t, err, cause)
		require.False(t, launched, "CA fallback hid uncertainty and launched main work")
		capacity := first.ParallelismSem.ShortCapacity()
		require.Equal(t, "quarantined", capacity.State)
		require.NotNil(t, capacity.Holder)
		require.Equal(t, state.id, capacity.Holder.ExecID)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err = second.run(ctx, declaredShortState("later protected request", "other session"), namedSetupFunc{"must refuse", func(context.Context, *execState) error { t.Fatal("borrowed quarantined capacity"); return nil }})
		require.ErrorContains(t, err, "quarantined")
	})
}

func TestShortExecutionAllowanceStopsOwnedProcessThroughExistingKiller(t *testing.T) {
	client, _ := admissionClients(t, 8)
	state := declaredShortState("owned overrun process", "short owner")
	state.execMD.ShortExecutionTimeoutMs = 1000
	pidfile := filepath.Join(t.TempDir(), "owned.pid")
	child := exec.Command("sleep", "60")
	childEnded := make(chan struct{})
	state.cleanups.Add("verify owned process ended", func() error {
		select {
		case <-childEnded:
			return nil
		default:
			return errors.New("cleanup began while owned process remained active")
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err := client.run(ctx, state, namedSetupFunc{"existing process owner", func(ctx context.Context, _ *execState) error {
		return client.callWithIO(ctx, &executor.ProcessInfo{}, nil, procKiller{id: state.id, pidfile: pidfile},
			func(_ context.Context, started chan<- int, _ runc.IO, _ runc.ConsoleSocket, _ string) error {
				if err := child.Start(); err != nil {
					close(childEnded)
					return err
				}
				if err := os.WriteFile(pidfile, []byte(strconv.Itoa(child.Process.Pid)), 0o600); err != nil {
					_ = child.Process.Kill()
					_ = child.Wait()
					close(childEnded)
					return err
				}
				started <- child.Process.Pid
				err := child.Wait()
				close(childEnded)
				return err
			})
	}})
	require.ErrorContains(t, err, "short execution allowance")
	require.NotNil(t, child.ProcessState, "native process wait did not complete")
	status, ok := child.ProcessState.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	require.Equal(t, syscall.SIGKILL, status.Signal(), "allowance did not stop the actual owned process through SIGKILL")
}

func TestShortExecutionExpiryCannotBeAcceptedAsExitZero(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, _ := admissionClients(t, 8)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := client.run(ctx, declaredShortState("accepted-zero race", "short owner"), namedSetupFunc{"accepted native exit", func(ctx context.Context, _ *execState) error {
			<-ctx.Done()
			return exitError(ctx, "", nil, []int{0})
		}})
		require.ErrorContains(t, err, "short execution allowance")
	})
}

func TestShortExecutionExpiredSetupCannotLaunchNextPhase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, _ := admissionClients(t, 8)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var launched bool
		err := client.run(ctx, declaredShortState("expired setup", "short owner"),
			namedSetupFunc{"recoverable setup", func(ctx context.Context, _ *execState) error {
				<-ctx.Done()
				return nil
			}},
			namedSetupFunc{"must not launch", func(context.Context, *execState) error { launched = true; return nil }})
		require.ErrorContains(t, err, "short execution allowance")
		require.False(t, launched)
	})
}

func TestShortExecutionCancellationBeforePIDReadinessDoesNotLoseKill(t *testing.T) {
	for _, parentFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("parentFirst=%t", parentFirst), func(t *testing.T) {
			pidfile := filepath.Join(t.TempDir(), "owned.pid")
			child := exec.Command("sleep", "60")
			var owned atomic.Pointer[os.Process]
			var fallbackUsed atomic.Bool
			fallback := time.AfterFunc(5*time.Second, func() {
				if process := owned.Load(); process != nil {
					fallbackUsed.Store(true)
					_ = process.Kill()
				}
			})
			defer fallback.Stop()
			synctest.Test(t, func(t *testing.T) {
				client, _ := admissionClients(t, 8)
				state := declaredShortState("late PID", "short owner")
				if parentFirst {
					state.execMD.ShortExecutionTimeoutMs = MaxShortExecutionTimeoutMs
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				err := client.run(ctx, state, namedSetupFunc{"real runtime readiness boundary", func(ctx context.Context, _ *execState) error {
					return client.callWithIO(ctx, &executor.ProcessInfo{}, nil, procKiller{id: state.id, pidfile: pidfile},
						func(runtimeCtx context.Context, started chan<- int, _ runc.IO, _ runc.ConsoleSocket, _ string) error {
							<-ctx.Done()
							synctest.Wait()
							if runtimeCtx.Err() != nil {
								return context.Cause(ctx)
							}
							if err := child.Start(); err != nil {
								return err
							}
							owned.Store(child.Process)
							if err := os.WriteFile(pidfile, []byte(strconv.Itoa(child.Process.Pid)), 0o600); err != nil {
								_ = child.Process.Kill()
								_ = child.Wait()
								owned.Store(nil)
								return err
							}
							started <- child.Process.Pid
							native := child.Wait()
							owned.Store(nil)
							return exitError(ctx, "", native, []int{0})
						})
				}})
				if parentFirst {
					require.ErrorIs(t, err, context.DeadlineExceeded)
				} else {
					require.ErrorContains(t, err, "short execution allowance")
				}
				require.False(t, fallbackUsed.Load(), "fixture cleanup, not engine cancellation, killed the late-started process")
				require.NotNil(t, child.Process, "controlled runtime did not launch after cancellation settled")
				if child.Process != nil {
					require.NotNil(t, child.ProcessState, "late-started owned process was not reaped")
					require.Equal(t, syscall.SIGKILL, child.ProcessState.Sys().(syscall.WaitStatus).Signal())
				}
			})
		})
	}
}

func TestShortExecutionUnsupportedLimitsDoNotInventReserve(t *testing.T) {
	for _, limit := range []int{0, 1, 2, 3} {
		admission, err := NewExecutionAdmission(limit)
		require.NoError(t, err)
		opts, err := NewOpts(Opts{ParallelismSem: admission})
		require.NoError(t, err)
		client := &Client{Opts: opts}
		var ran bool
		err = client.run(t.Context(), declaredShortState("unsupported short declaration", "short owner"),
			namedSetupFunc{"must not start", func(context.Context, *execState) error { ran = true; return nil }})
		require.ErrorContains(t, err, "at least four")
		require.False(t, ran)
	}
}

func TestShortExecutionProtectedFIFOAndQueuedCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := admissionClients(t, 8)
		entered := make(chan string, 16)
		ordinary := make(chan struct{})
		initialShort := make(chan struct{})
		pending := make(chan struct{})
		defer close(ordinary)
		defer close(initialShort)
		defer close(pending)
		for i := range 7 {
			launchAdmissionLeaf(t, first, admissionState(fmt.Sprintf("ordinary holder %d", i)), entered, ordinary)
			<-entered
		}
		launchAdmissionLeaf(t, first, declaredShortState("initial short", "initial owner"), entered, initialShort)
		<-entered
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cancelled := make(chan error, 1)
		go func() {
			cancelled <- second.run(ctx, declaredShortState("cancelled short", "S"), namedSetupFunc{"must not start", func(context.Context, *execState) error {
				entered <- "cancelled short"
				return nil
			}})
		}()
		synctest.Wait()
		for _, id := range []string{"S first", "S second"} {
			launchAdmissionLeaf(t, second, declaredShortState(id, "S"), entered, pending)
			synctest.Wait()
		}
		cancel()
		require.ErrorIs(t, <-cancelled, context.Canceled)
		initialShort <- struct{}{}
		require.Equal(t, "S first", <-entered)
		pending <- struct{}{}
		require.Equal(t, "S second", <-entered)
	})
}

func TestShortExecutionProtectedSessionsReceiveFairFutureTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := admissionClients(t, 8)
		entered := make(chan string, 16)
		initial := make(chan struct{})
		ordinary := make(chan struct{})
		pending := make(chan struct{})
		defer close(initial)
		defer close(ordinary)
		defer close(pending)
		launchAdmissionLeaf(t, first, declaredShortState("initial short", "initial owner"), entered, initial)
		<-entered
		for i := range 7 {
			launchAdmissionLeaf(t, first, admissionState(fmt.Sprintf("ordinary holder %d", i)), entered, ordinary)
			<-entered
		}
		for _, id := range []string{"A first", "A second"} {
			launchAdmissionLeaf(t, first, declaredShortState(id, "A"), entered, pending)
			synctest.Wait()
		}
		launchAdmissionLeaf(t, second, declaredShortState("B first", "B"), entered, pending)
		synctest.Wait()
		initial <- struct{}{}
		require.Equal(t, "A first", <-entered)
		pending <- struct{}{}
		require.Equal(t, "B first", <-entered)
		pending <- struct{}{}
		require.Equal(t, "A second", <-entered)
	})
}

func TestShortExecutionParentCancellationKeepsPermitThroughCleanup(t *testing.T) {
	for _, deadlineDuringCleanup := range []bool{false, true} {
		t.Run(fmt.Sprintf("deadlineDuringCleanup=%t", deadlineDuringCleanup), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first, second := admissionClients(t, 8)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				started := make(chan struct{})
				cleanupEntered := make(chan struct{})
				finishCleanup := make(chan struct{})
				state := declaredShortState("cancelled active short", "A")
				state.cleanups.Add("controlled cleanup", func() error {
					close(cleanupEntered)
					<-finishCleanup
					return nil
				})
				done := make(chan error, 1)
				go func() {
					done <- first.run(ctx, state, namedSetupFunc{"cancelled process", func(ctx context.Context, _ *execState) error {
						close(started)
						<-ctx.Done()
						return context.Cause(ctx)
					}})
				}()
				<-started
				cancel()
				<-cleanupEntered
				entered := make(chan string, 1)
				laterRelease := make(chan struct{})
				defer close(laterRelease)
				defer close(finishCleanup)
				later := launchAdmissionLeaf(t, second, declaredShortState("after cancellation", "B"), entered, laterRelease)
				synctest.Wait()
				select {
				case id := <-entered:
					t.Fatalf("protected work entered before cancelled owner's cleanup completed: %s", id)
				default:
				}
				if deadlineDuringCleanup {
					time.Sleep(101 * time.Millisecond)
					synctest.Wait()
					capacity := first.ParallelismSem.ShortCapacity()
					require.Equal(t, "draining", capacity.State)
					require.NotNil(t, capacity.Holder)
					require.Equal(t, state.id, capacity.Holder.ExecID)
					require.Equal(t, "ShortExecutionReclamationPending", capacity.Holder.Cause)
					select {
					case err := <-later:
						require.ErrorContains(t, err, "ShortExecutionReclamationPending")
					case <-time.After(time.Second):
						t.Fatal("allowance left a protected waiter blocked behind cancelled parent cleanup")
					}
					select {
					case id := <-entered:
						t.Fatalf("protected phase started after its parent's pending cleanup exceeded the allowance: %s", id)
					default:
					}
				}
				finishCleanup <- struct{}{}
				require.ErrorIs(t, <-done, context.Canceled)
				if !deadlineDuringCleanup {
					require.Equal(t, "after cancellation", <-entered)
					laterRelease <- struct{}{}
					require.NoError(t, <-later)
				} else {
					require.NoError(t, second.run(t.Context(), declaredShortState("after reclaimed parent", "B"), namedSetupFunc{"new protected request after cleanup", func(context.Context, *execState) error { return nil }}))
				}
				require.Equal(t, "ready", first.ParallelismSem.ShortCapacity().State)
			})
		})
	}
}

func TestShortExecutionUnderBudgetPreservesNativeExitEvidence(t *testing.T) {
	for _, declared := range []bool{false, true} {
		for _, status := range []int{0, 7} {
			for _, accepted := range []bool{false, true} {
				client, _ := admissionClients(t, 8)
				state := admissionState("ordinary native exit")
				if declared {
					state = declaredShortState("short native exit", "short owner")
					state.execMD.ShortExecutionTimeoutMs = MaxShortExecutionTimeoutMs
				}
				statusFile := filepath.Join(t.TempDir(), "exit")
				err := client.run(t.Context(), state, namedSetupFunc{"native exit", func(ctx context.Context, _ *execState) error {
					var native error
					if status != 0 {
						native = &runc.ExitError{Status: status}
					}
					valid := []int{0}
					if accepted {
						valid = []int{0, 7}
					}
					return exitError(ctx, statusFile, native, valid)
				}})
				if status == 0 || accepted {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
					var fault *ExecutionAdmissionError
					require.False(t, errors.As(err, &fault))
				}
				data, readErr := os.ReadFile(statusFile)
				require.NoError(t, readErr)
				require.Equal(t, strconv.Itoa(status), string(data))
			}
		}
	}
}

func TestShortExecutionAdmissionEvidenceNamesOwnerAndLifetime(t *testing.T) {
	client, _ := admissionClients(t, 8)
	recorded, ctx, span := newRecordingRoot("actual admitted leaf")
	state := admissionState("actual exec identity")
	state.sessionID = "actual session identity"
	state.cleanups.Add("owned cleanup", func() error {
		trace.SpanFromContext(ctx).AddEvent("test.cleanup.completed")
		return nil
	})
	require.NoError(t, client.run(ctx, state, namedSetupFunc{"completed body", func(context.Context, *execState) error { return nil }}))
	span.End()
	require.Len(t, recorded.Ended(), 1)
	observation := recorded.Ended()[0]
	execID, ok := attrStr(observation, "dagger.io/execution.admission.exec")
	require.True(t, ok)
	require.Equal(t, state.id, execID)
	sessionID, ok := attrStr(observation, "dagger.io/execution.admission.session")
	require.True(t, ok)
	require.Equal(t, state.sessionID, sessionID)
	class, ok := attrStr(observation, "dagger.io/execution.admission.class")
	require.True(t, ok)
	require.Equal(t, "ordinary", class)
	var events []string
	for _, event := range observation.Events() {
		events = append(events, event.Name)
	}
	require.Equal(t, []string{"exec.admission.queued", "exec.admission.acquired", "test.cleanup.completed", "exec.admission.released"}, events)
}
