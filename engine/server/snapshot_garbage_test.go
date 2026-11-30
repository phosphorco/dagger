package server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"

	"github.com/dagger/dagger/core"
	bkcache "github.com/dagger/dagger/engine/snapshots"
	"github.com/dagger/dagger/engine/snapshots/testutil"
)

func requireSnapshotExists(t *testing.T, store *testutil.Store, snapshotID string) {
	t.Helper()
	_, err := store.Snapshots.Stat(context.Background(), snapshotID)
	require.NoError(t, err, "snapshot %s should still be on disk", snapshotID)
}

func requireSnapshotCollected(t *testing.T, store *testutil.Store, snapshotID string) {
	t.Helper()
	_, err := store.Snapshots.Stat(context.Background(), snapshotID)
	require.True(t, cerrdefs.IsNotFound(err), "snapshot %s still exists: %v", snapshotID, err)
}

func TestSnapshotGarbageCollectsReleasedSnapshots(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)

	garbage := newSnapshotGarbage(store.DB, store.Manager.PruneCollectedMetadata)
	require.True(t, garbage.pending.Load(), "deletions by an earlier process are unknown, so the first pass must collect")

	kept, _ := store.Build(t, nil, "kept", "kept data")
	released, releasedOwner := store.Build(t, nil, "released", "released data")
	require.NoError(t, garbage.CollectIfPending(ctx))
	require.False(t, garbage.pending.Load())

	releasedID := released.SnapshotID()
	require.NoError(t, released.Release(ctx))
	require.NoError(t, store.Manager.RemoveLease(ctx, releasedOwner))
	require.True(t, garbage.pending.Load(), "removing the last lease must mark garbage pending")
	requireSnapshotExists(t, store, releasedID)

	require.NoError(t, garbage.CollectIfPending(ctx))
	require.False(t, garbage.pending.Load())
	requireSnapshotCollected(t, store, releasedID)
	testutil.CheckFile(t, kept, "kept", "kept data")
}

// A GC pass whose policies remove nothing must still reclaim released
// snapshots. Before, collection only ran after a prune removed an entry, so
// an engine whose policies never removed anything kept that data forever.
func TestGCLockedCollectsGarbageWhenPruneRemovesNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	garbage := newSnapshotGarbage(store.DB, store.Manager.PruneCollectedMetadata)

	kept, _ := store.Build(t, nil, "kept", "kept data")
	released, releasedOwner := store.Build(t, nil, "released", "released data")
	releasedID := released.SnapshotID()
	require.NoError(t, released.Release(ctx))
	require.NoError(t, store.Manager.RemoveLease(ctx, releasedOwner))
	requireSnapshotExists(t, store, releasedID)

	srv := &Server{
		rootDir:         t.TempDir(),
		engineCache:     newGCTestCache(t),
		snapshotGarbage: garbage,
		// Every policy keeps recent entries, so the prune removes nothing.
		workerGCPolicies: []dagqlCachePrunePolicy{{All: true, KeepDuration: 72 * time.Hour, MaxUsedSpace: 1}},
	}
	require.NoError(t, srv.gcLocked(ctx, localCacheGCScheduled))
	require.False(t, garbage.pending.Load())
	requireSnapshotCollected(t, store, releasedID)
	testutil.CheckFile(t, kept, "kept", "kept data")
}

// Disabling GC stops pruning, not the collection of data nothing references.
func TestGCLockedCollectsGarbageWithGCDisabled(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	garbage := newSnapshotGarbage(store.DB, store.Manager.PruneCollectedMetadata)

	released, releasedOwner := store.Build(t, nil, "released", "released data")
	releasedID := released.SnapshotID()
	require.NoError(t, released.Release(ctx))
	require.NoError(t, store.Manager.RemoveLease(ctx, releasedOwner))

	// With gc.enabled=false there are no worker policies and structural
	// pruning is off.
	srv := &Server{
		rootDir:         t.TempDir(),
		engineCache:     newGCTestCache(t),
		snapshotGarbage: garbage,
	}
	require.NoError(t, srv.gcLocked(ctx, localCacheGCScheduled))
	requireSnapshotCollected(t, store, releasedID)
}

// An explicit prune that removes no entries still reclaims released data.
func TestExplicitPruneCollectsReleasedSnapshots(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	garbage := newSnapshotGarbage(store.DB, store.Manager.PruneCollectedMetadata)

	released, releasedOwner := store.Build(t, nil, "released", "released data")
	releasedID := released.SnapshotID()
	require.NoError(t, released.Release(ctx))
	require.NoError(t, store.Manager.RemoveLease(ctx, releasedOwner))

	srv := &Server{rootDir: t.TempDir(), engineCache: newGCTestCache(t), snapshotGarbage: garbage}
	_, err := srv.PruneEngineLocalCacheEntries(ctx, core.EngineCachePruneOptions{})
	require.NoError(t, err)
	requireSnapshotCollected(t, store, releasedID)
}

func TestSnapshotGarbageReleasesCollectedHashRecords(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	garbage := newSnapshotGarbage(store.DB, store.Manager.PruneCollectedMetadata)
	const count = 40
	const recordBytes = 2 << 20

	kept, _ := store.Build(t, nil, "kept", "kept data")
	keptMetadata := kept.(bkcache.RefMetadata)
	keptHash := []byte("live content hash record")
	require.NoError(t, keptMetadata.SetExternal(bkcache.ContentHashMetadataKey, keptHash))
	require.NoError(t, keptMetadata.SetString("probe.retained", "kept", "probe:kept"))

	ids := make([]string, 0, count)
	for i := range count {
		ref, owner := store.Build(t, nil, "file", fmt.Sprintf("v%d", i))
		md := ref.(bkcache.RefMetadata)
		require.NoError(t, md.SetExternal(bkcache.ContentHashMetadataKey, make([]byte, recordBytes)))
		require.NoError(t, md.SetString("probe.retained", "released", fmt.Sprintf("probe:released:%d", i)))
		ids = append(ids, ref.SnapshotID())
		require.NoError(t, ref.Release(ctx))
		require.NoError(t, store.Manager.RemoveLease(ctx, owner))
	}

	require.NoError(t, garbage.Collect(ctx))
	for _, id := range ids {
		requireSnapshotCollected(t, store, id)
	}
	released, err := store.Manager.Search(ctx, "probe:released:", true)
	require.NoError(t, err)
	t.Run("collected records are released", func(t *testing.T) {
		require.Empty(t, released)
	})
	t.Run("live record remains reusable", func(t *testing.T) {
		requireSnapshotExists(t, store, kept.SnapshotID())
		live, err := store.Manager.Search(ctx, "probe:kept", false)
		require.NoError(t, err)
		require.Len(t, live, 1)
		data, err := live[0].GetExternal(bkcache.ContentHashMetadataKey)
		require.NoError(t, err)
		require.Equal(t, keptHash, data)
		testutil.CheckFile(t, kept, "kept", "kept data")
	})
}

func TestSnapshotGarbageRetriesMetadataCleanup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := testutil.NewStore(t)
	failure := errors.New("metadata lookup unavailable")
	fail := true
	garbage := newSnapshotGarbage(store.DB, func(ctx context.Context) error {
		if fail {
			return failure
		}
		return store.Manager.PruneCollectedMetadata(ctx)
	})
	ref, owner := store.Build(t, nil, "released", "released data")
	require.NoError(t, ref.(bkcache.RefMetadata).SetString("probe", "released", "probe:released"))
	require.NoError(t, ref.Release(ctx))
	require.NoError(t, store.Manager.RemoveLease(ctx, owner))
	require.ErrorIs(t, garbage.CollectIfPending(ctx), failure)
	require.True(t, garbage.pending.Load())
	requireSnapshotCollected(t, store, ref.SnapshotID())
	fail = false
	require.NoError(t, garbage.CollectIfPending(ctx))
	require.False(t, garbage.pending.Load())
	found, err := store.Manager.Search(ctx, "probe:released", false)
	require.NoError(t, err)
	require.Empty(t, found)
}
