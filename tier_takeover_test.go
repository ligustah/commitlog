package commitlog

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func handOver(t *testing.T, p replicaPair) {
	t.Helper()
	require.NoError(t, p.owner.SetTierReadOnly(defaultTierName, true))
	require.NoError(t, p.follower.SetTierReadOnly(defaultTierName, false))
}

func manifestKeys(t *testing.T, l *commitLog) map[string]bool {
	t.Helper()
	tier, err := l.TierManifest()
	require.NoError(t, err)
	keys := make(map[string]bool, len(tier))
	for _, o := range tier {
		keys[o.LogKey] = true
	}
	return keys
}

// A follower promoted before it ever followed the tier publishes on its first
// clean pass. That manifest must still name what its predecessor uploaded, and
// its first offload adopts those objects rather than uploading the same offsets
// again.
func TestANewOwnerAdoptsInsteadOfUploading(t *testing.T) {
	p := replicas(t, 64, 64, Options{})
	want := readFrom(t, p.follower)
	n, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Positive(t, n)
	previous := manifestKeys(t, p.owner)
	objects := storeKeys(t, p.store)

	handOver(t, p)
	require.NoError(t, p.follower.Clean())
	require.Equal(t, previous, manifestKeys(t, p.follower),
		"the new owner's first publish dropped its predecessor's objects")

	adopted, err := p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Equal(t, n, adopted)
	require.Equal(t, objects, storeKeys(t, p.store), "nothing was uploaded twice")
	require.Equal(t, previous, manifestKeys(t, p.follower))
	require.Equal(t, p.owner.LocalBytes(), p.follower.LocalBytes())
	require.Equal(t, want, readFrom(t, p.follower))
}

// Where the new owner's segments do not end where its predecessor's objects do,
// it cuts its own segment at the object's end rather than upload a second copy
// of those offsets. A second copy would supersede objects the old owner, now a
// follower, is serving — and it would have nothing to swap to.
func TestATakeoverAcrossDifferentBoundariesLeavesNoOrphans(t *testing.T) {
	p := replicas(t, 64, 128, Options{})
	want := readFrom(t, p.follower)
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	objects := storeKeys(t, p.store)

	handOver(t, p)
	_, err = p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Equal(t, want, readFrom(t, p.follower))
	require.Equal(t, objects, storeKeys(t, p.store), "the new owner uploaded over its predecessor")

	// The old owner follows the new manifest before the superseded objects go,
	// which is the order a cluster runs in: every replica on the schedule.
	_, err = p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, p.follower.Clean())
	}
	orphans, err := p.follower.UnreferencedObjects()
	require.NoError(t, err)
	require.Empty(t, orphans)
	require.Equal(t, want, readFrom(t, p.follower))
	require.Equal(t, want, readFrom(t, p.owner))
}

// What a rewrite superseded waits in the reclaim queue for the readers still on
// it. The sweep reports what nothing references, and the queue is a reference:
// feeding the sweep to DeleteStoreObjects must not delete around it.
func TestTheSweepSparesObjectsWaitingToBeReclaimed(t *testing.T) {
	p := replicas(t, 64, 64, Options{Compact: true})
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	_, err = p.owner.CleanWithSpec(CleanSpec{Ceiling: At(p.last + 1), TombstoneGCBelow: p.last + 1,
		TierJoinBelow: map[string]int64{defaultTierName: 1 << 20}})
	require.NoError(t, err)

	p.owner.tierMu.RLock()
	queued := len(p.owner.reclaim)
	p.owner.tierMu.RUnlock()
	require.Positive(t, queued, "the pass must have superseded something")
	orphans, err := p.owner.UnreferencedObjects()
	require.NoError(t, err)
	require.Empty(t, orphans)
}
