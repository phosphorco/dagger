package snapshots_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/containerd/containerd/v2/core/leases"
	ctdsnapshots "github.com/containerd/containerd/v2/core/snapshots"
	engineslog "github.com/dagger/dagger/engine/slog"
	bkcache "github.com/dagger/dagger/engine/snapshots"
	"github.com/dagger/dagger/engine/snapshots/testutil"
	"github.com/stretchr/testify/require"
)

type metadataCleanupSnapshotter struct {
	bkcache.Snapshotter
	afterWalk func()
	walkErr   error
	statErr   error
}

func (s *metadataCleanupSnapshotter) Walk(ctx context.Context, fn ctdsnapshots.WalkFunc, filters ...string) error {
	if s.walkErr != nil {
		return s.walkErr
	}
	if err := s.Snapshotter.Walk(ctx, fn, filters...); err != nil {
		return err
	}
	if s.afterWalk != nil {
		s.afterWalk()
	}
	return nil
}

func (s *metadataCleanupSnapshotter) Stat(ctx context.Context, id string) (ctdsnapshots.Info, error) {
	if s.statErr != nil {
		return ctdsnapshots.Info{}, s.statErr
	}
	return s.Snapshotter.Stat(ctx, id)
}

func newMetadataCleanupManager(t *testing.T, store *testutil.Store, snapshotter bkcache.Snapshotter) bkcache.SnapshotManager {
	t.Helper()
	manager, err := bkcache.NewSnapshotManager(bkcache.SnapshotManagerOpt{
		Snapshotter: snapshotter, LeaseManager: store.Leases, MountPoolRoot: t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, manager.Close()) })
	return manager
}

func TestCollectedMetadataPreservesSnapshotCreatedAfterWalk(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	snapshotter := &metadataCleanupSnapshotter{Snapshotter: store.Snapshots}
	manager := newMetadataCleanupManager(t, store, snapshotter)
	snapshotter.afterWalk = func() {
		ref, _ := store.Build(t, nil, "late", "still present")
		observed, err := manager.GetBySnapshotID(ctx, ref.SnapshotID())
		require.NoError(t, err)
		require.NoError(t, observed.(bkcache.RefMetadata).SetExternal(bkcache.ContentHashMetadataKey, []byte("late hash")))
		require.NoError(t, observed.(bkcache.RefMetadata).SetString("probe", "late", "probe:late"))
	}
	require.NoError(t, manager.PruneCollectedMetadata(ctx))
	found, err := manager.Search(ctx, "probe:late", false)
	require.NoError(t, err)
	require.Len(t, found, 1)
	data, err := found[0].GetExternal(bkcache.ContentHashMetadataKey)
	require.NoError(t, err)
	require.Equal(t, []byte("late hash"), data)
}

func TestCollectedMetadataPreservesRecordsOnLookupFailure(t *testing.T) {
	for _, phase := range []string{"walk", "stat"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			store := testutil.NewStore(t)
			ref, _ := store.Build(t, nil, "kept", "kept data")
			snapshotter := &metadataCleanupSnapshotter{Snapshotter: store.Snapshots}
			manager := newMetadataCleanupManager(t, store, snapshotter)
			observed, err := manager.GetBySnapshotID(ctx, ref.SnapshotID())
			require.NoError(t, err)
			require.NoError(t, observed.(bkcache.RefMetadata).SetExternal(bkcache.ContentHashMetadataKey, []byte("kept hash")))
			require.NoError(t, observed.(bkcache.RefMetadata).SetString("probe", "kept", "probe:kept"))
			failure := errors.New("snapshot backend unavailable")
			if phase == "walk" {
				snapshotter.walkErr = failure
			} else {
				snapshotter.afterWalk = func() {
					late, _ := store.Build(t, nil, "late", "late data")
					observed, err := manager.GetBySnapshotID(ctx, late.SnapshotID())
					require.NoError(t, err)
					require.NoError(t, observed.(bkcache.RefMetadata).SetString("probe", "kept", "probe:late"))
					snapshotter.statErr = failure
				}
			}
			require.ErrorIs(t, manager.PruneCollectedMetadata(ctx), failure)
			found, err := manager.Search(ctx, "probe:kept", false)
			require.NoError(t, err)
			require.Len(t, found, 1)
			data, err := found[0].GetExternal(bkcache.ContentHashMetadataKey)
			require.NoError(t, err)
			require.Equal(t, []byte("kept hash"), data)
			if phase == "stat" {
				late, err := manager.Search(ctx, "probe:late", false)
				require.NoError(t, err)
				require.Len(t, late, 1)
			}
		})
	}
}

func TestCollectedMetadataReleasesOnlyDeletedUnopenedHashes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	kept, _ := store.Build(t, nil, "kept", "kept data")
	released, owner := store.Build(t, nil, "released", "released data")
	manager := newMetadataCleanupManager(t, store, store.Snapshots)
	require.NoError(t, manager.LoadPersistentMetadata(bkcache.PersistentMetadataRows{
		ContentHashes: []bkcache.SnapshotContentHashRow{
			{SnapshotID: kept.SnapshotID(), Data: []byte("kept hash")},
			{SnapshotID: released.SnapshotID(), Data: []byte("released hash")},
		},
	}))
	require.NoError(t, manager.AttachLease(ctx, "unopened-kept", kept.SnapshotID()))
	require.NoError(t, manager.AttachLease(ctx, "unopened-released", released.SnapshotID()))
	require.Len(t, manager.PersistentMetadataRows().ContentHashes, 2)
	require.NoError(t, released.Release(ctx))
	require.NoError(t, store.Manager.RemoveLease(ctx, owner))
	require.NoError(t, store.Leases.Delete(ctx, leases.Lease{ID: "unopened-released"}))
	store.GC(t)
	require.NoError(t, manager.PruneCollectedMetadata(ctx))
	require.Equal(t, []bkcache.SnapshotContentHashRow{
		{SnapshotID: kept.SnapshotID(), Data: []byte("kept hash")},
	}, manager.PersistentMetadataRows().ContentHashes)
	testutil.CheckFile(t, kept, "kept", "kept data")
}

func TestCollectedMetadataPreservesConcurrentCommits(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	started := make(chan struct{})
	done := make(chan struct{})
	defer func() { <-done }()
	go func() {
		defer close(done)
		close(started)
		for range 10 {
			ref, _ := store.Build(t, nil, "kept", "concurrent data")
			md := ref.(bkcache.RefMetadata)
			require.NoError(t, md.SetExternal(bkcache.ContentHashMetadataKey, []byte("concurrent hash")))
			require.NoError(t, md.SetString("probe", "concurrent", "probe:concurrent"))
		}
	}()
	<-started
	for range 10 {
		require.NoError(t, store.Manager.PruneCollectedMetadata(ctx))
	}
	<-done
	found, err := store.Manager.Search(ctx, "probe:concurrent", false)
	require.NoError(t, err)
	require.Len(t, found, 10)
	for _, md := range found {
		_, err := store.Snapshots.Stat(ctx, md.SnapshotID())
		require.NoError(t, err)
		data, err := md.GetExternal(bkcache.ContentHashMetadataKey)
		require.NoError(t, err)
		require.Equal(t, []byte("concurrent hash"), data)
	}
}

type metadataLogWriter func([]byte) (int, error)

func (w metadataLogWriter) Write(p []byte) (int, error) { return w(p) }

func TestCollectedMetadataReportsLockHoldAfterUnlock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	var output bytes.Buffer
	logger := engineslog.New(slog.NewJSONHandler(metadataLogWriter(func(p []byte) (int, error) {
		_, err := store.Manager.Search(ctx, "probe:", true)
		require.NoError(t, err)
		return output.Write(p)
	}), nil))
	ctx = engineslog.WithLogger(ctx, logger)
	require.NoError(t, store.Manager.PruneCollectedMetadata(ctx))
	var event struct {
		Message     string `json:"msg"`
		LockHeldFor *int64 `json:"lockHeldFor"`
	}
	require.NoError(t, json.Unmarshal(output.Bytes(), &event))
	require.Equal(t, "collected snapshot metadata", event.Message)
	require.NotNil(t, event.LockHeldFor)
	require.GreaterOrEqual(t, *event.LockHeldFor, int64(0))
}
