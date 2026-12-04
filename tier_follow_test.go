package commitlog

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type replicaPair struct {
	owner, follower *commitLog
	store           *FileSegmentStore
	last            int64
}

// replicas opens an owner and a follower over one store and appends the same
// records to both, each with its own segment size.
func replicas(t *testing.T, ownerSeg, followerSeg int64, opts Options) replicaPair {
	t.Helper()
	root := tempDir(t)
	store, err := NewFileSegmentStore(filepath.Join(root, "store"))
	require.NoError(t, err)
	open := func(name string, seg int64, readOnly bool) *commitLog {
		o := opts
		o.Path, o.MaxSegmentBytes = filepath.Join(root, name), seg
		o.Tiers, o.DisableAutoClean = oneTierReadOnly(store, readOnly), true
		l, cleanup := setupWithOptions(t, o)
		t.Cleanup(cleanup)
		return l
	}
	p := replicaPair{owner: open("owner", ownerSeg, false), follower: open("follower", followerSeg, true), store: store}
	for _, l := range []*commitLog{p.owner, p.follower} {
		for i := 0; i < 24; i++ {
			offs, err := l.Append([]*Message{{Key: []byte(fmt.Sprintf("k%d", i%6)), Value: []byte("padding value")}})
			require.NoError(t, err)
			p.last = offs[0]
		}
		l.SetHighWatermark(p.last)
	}
	return p
}

func localSegments(l *commitLog) (local, offloaded int) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	for _, s := range l.segments {
		if s.isOffloaded() {
			offloaded++
		} else {
			local++
		}
	}
	return local, offloaded
}

// A follower on the owner's schedule ends up holding locally only what the tier
// does not, reads the same records, and writes nothing.
func TestAFollowerFreesWhatTheTierCovers(t *testing.T) {
	p := replicas(t, 64, 64, Options{})
	want := readFrom(t, p.follower)
	before := p.follower.LocalBytes()

	n, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Positive(t, n)
	keys := storeKeys(t, p.store)

	freed, err := p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Equal(t, n, freed)
	require.Equal(t, p.owner.LocalBytes(), p.follower.LocalBytes())
	require.Less(t, p.follower.LocalBytes(), before)
	require.Equal(t, keys, storeKeys(t, p.store), "a follower writes nothing")
	require.Equal(t, want, readFrom(t, p.follower))

	again, err := p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Zero(t, again)

	// And it reopens onto the same objects, with nothing local left to win.
	require.NoError(t, p.follower.Close())
	reopened, err := New(p.follower.Options)
	require.NoError(t, err)
	defer reopened.Close()
	require.Equal(t, want, readFrom(t, reopened))
	require.Equal(t, p.owner.LocalBytes(), reopened.LocalBytes())
}

// Replicas cut segments where their own byte counts say to. Coverage is by
// offset range, so a follower whose boundaries are a subset of the owner's still
// swaps, several of its segments at a time for several objects.
func TestAFollowerSwapsAcrossDifferentBoundaries(t *testing.T) {
	p := replicas(t, 64, 128, Options{})
	want := readFrom(t, p.follower)
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)

	freed, err := p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Positive(t, freed)
	require.Equal(t, want, readFrom(t, p.follower))
	_, offloaded := localSegments(p.follower)
	require.Less(t, freed, offloaded, "its segments each span more than one object")

	// A prefix of the tier, cut inside the follower's segments where an object
	// ends there. Only the object ending inside the active segment stays out.
	tier, err := p.follower.TierManifest()
	require.NoError(t, err)
	mine, err := p.follower.tierState()
	require.NoError(t, err)
	require.Equal(t, tier[:len(tier)-1], mine)
}

// A reader inside the segment that gets cut reads on in order, across the cut.
func TestAReaderCrossesASplitSegment(t *testing.T) {
	p := replicas(t, 64, 128, Options{})
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	tier, err := p.owner.TierManifest()
	require.NoError(t, err)
	cut := tier[len(tier)-1].EndOffset

	r, err := p.follower.NewReader(From(cut-2), Uncommitted())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	headers := make([]byte, HeaderBufferLen)
	_, off, _, _, err := r.ReadMessage(ctx, headers)
	require.NoError(t, err)
	require.Equal(t, cut-2, off)

	_, err = p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	for want := cut - 1; want <= p.last; want++ {
		_, off, _, _, err := r.ReadMessage(ctx, headers)
		require.NoError(t, err)
		require.Equal(t, want, off)
	}
}

// Nothing the follower has not committed is swapped for the owner's copy.
func TestAFollowerSwapsNothingAboveItsHighWatermark(t *testing.T) {
	p := replicas(t, 64, 64, Options{})
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)

	p.follower.mu.Lock()
	p.follower.hw = 3
	p.follower.mu.Unlock()
	_, err = p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	p.follower.mu.RLock()
	defer p.follower.mu.RUnlock()
	for _, s := range p.follower.segments {
		if s.isOffloaded() {
			require.LessOrEqual(t, s.NextOffset()-1, int64(3))
		}
	}
}

// A segment the owner kept local leaves a gap in the manifest. Its neighbours'
// LastOffset cannot show it, EndOffset does, and nothing past it is swapped.
func TestAFollowerDoesNotSwapAcrossAGapInTheTier(t *testing.T) {
	p := replicas(t, 64, 64, Options{})
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	tier, err := p.owner.TierManifest()
	require.NoError(t, err)
	require.Greater(t, len(tier), 4)

	gap := tier[2].BaseOffset
	kept := append(append([]TierObject{}, tier[:2]...), tier[3:]...)
	body, err := json.Marshal(tierManifest{Version: manifestVersion, Segments: kept})
	require.NoError(t, err)
	require.NoError(t, p.store.Put(manifestKey, bytes.NewReader(body), int64(len(body))))

	freed, err := p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Equal(t, 2, freed)
	p.follower.mu.RLock()
	defer p.follower.mu.RUnlock()
	for _, s := range p.follower.segments {
		if s.BaseOffset >= gap {
			require.False(t, s.isOffloaded(), "segment %d is past the gap", s.BaseOffset)
		}
	}
}

// The owner rewrites what it holds and reclaims what it superseded one pass
// later. A follower on the owner's objects follows the manifest to the rewrite.
func TestAFollowerFollowsTheOwnersRewrites(t *testing.T) {
	p := replicas(t, 64, 64, Options{Compact: true})
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	_, err = p.follower.OffloadBefore(p.last)
	require.NoError(t, err)

	before, err := p.owner.TierManifest()
	require.NoError(t, err)
	spec := CleanSpec{Ceiling: At(p.last + 1), TombstoneGCBelow: p.last + 1,
		TierJoinBelow: map[string]int64{defaultTierName: 1 << 20}}
	for i := 0; i < 2; i++ {
		_, err = p.owner.CleanWithSpec(spec)
		require.NoError(t, err)
	}
	want := readFrom(t, p.owner)

	_, err = p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Equal(t, want, readFrom(t, p.follower))
	ownerTier, err := p.owner.TierManifest()
	require.NoError(t, err)
	require.NotEqual(t, before, ownerTier, "the owner must have rewritten its tier")
	followerTier, err := p.follower.tierState()
	require.NoError(t, err)
	require.Equal(t, ownerTier, followerTier)
}

// What the owner's tier retention deleted is gone for the follower too, and the
// follower deletes nothing to get there.
func TestAFollowerFollowsTheOwnersRetention(t *testing.T) {
	p := replicas(t, 64, 64, Options{})
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)
	_, err = p.follower.OffloadBefore(p.last)
	require.NoError(t, err)

	before := storeKeys(t, p.store)
	p.owner.Tiers[0].MaxMessages = 4
	p.owner.deleteCleaner.Tiers[0].MaxMessages = 4
	require.NoError(t, p.owner.Clean())
	keys := storeKeys(t, p.store)
	require.Less(t, len(keys), len(before), "the owner's retention must have deleted objects")
	want := readFrom(t, p.owner)

	_, err = p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	require.Equal(t, want, readFrom(t, p.follower))
	require.Equal(t, keys, storeKeys(t, p.store))
}

// A reader already part-way through a segment the follower swaps keeps reading
// in order, out of the object that replaced it.
func TestAReaderCrossesAFollowerSwap(t *testing.T) {
	p := replicas(t, 64, 64, Options{})
	_, err := p.owner.OffloadBefore(p.last)
	require.NoError(t, err)

	r, err := p.follower.NewReader(From(0), Uncommitted())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	headers := make([]byte, HeaderBufferLen)
	var got []int64
	read := func(n int) {
		for i := 0; i < n; i++ {
			_, off, _, _, err := r.ReadMessage(ctx, headers)
			require.NoError(t, err)
			got = append(got, off)
		}
	}
	read(3)
	_, err = p.follower.OffloadBefore(p.last)
	require.NoError(t, err)
	read(int(p.last) + 1 - 3)
	for i, off := range got {
		require.EqualValues(t, i, off)
	}
}
