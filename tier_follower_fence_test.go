package commitlog

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// followerOverOwnersTier opens a read-only log over a store another log has
// offloaded into, so it holds offloaded segments whose objects it does not own.
func followerOverOwnersTier(t *testing.T, opts Options) (*commitLog, *FileSegmentStore) {
	t.Helper()
	root := tempDir(t)
	store, err := NewFileSegmentStore(filepath.Join(root, "store"))
	require.NoError(t, err)
	opts.MaxSegmentBytes = 64
	opts.DisableAutoClean = true

	ownerOpts := opts
	ownerOpts.Path = filepath.Join(root, "owner")
	ownerOpts.Tiers = oneTierReadOnly(store, false)
	owner, cleanup := setupWithOptions(t, ownerOpts)
	t.Cleanup(cleanup)
	var last int64
	for i := 0; i < 24; i++ {
		offs, err := owner.Append([]*Message{{Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte("padding value")}})
		require.NoError(t, err)
		last = offs[0]
	}
	owner.SetHighWatermark(last)
	n, err := owner.OffloadBefore(last)
	require.NoError(t, err)
	require.Positive(t, n)

	opts.Path = filepath.Join(root, "follower")
	opts.Tiers = oneTierReadOnly(store, true)
	follower, cleanup := setupWithOptions(t, opts)
	t.Cleanup(cleanup)
	for i := 0; i < 12; i++ {
		_, err := follower.Append([]*Message{{Key: []byte(fmt.Sprintf("k%d", i%3)), Value: []byte("padding value")}})
		require.NoError(t, err)
	}
	follower.SetHighWatermark(follower.NewestOffset())
	follower.mu.RLock()
	offloaded := 0
	for _, s := range follower.segments {
		if s.isOffloaded() {
			offloaded++
		}
	}
	follower.mu.RUnlock()
	require.Positive(t, offloaded, "the fixture must hold segments on the owner's objects")
	return follower, store
}

func storeKeys(t *testing.T, store SegmentStore) []string {
	t.Helper()
	keys, err := store.List()
	require.NoError(t, err)
	return keys
}

// Every maintenance path a follower runs drops segments, and none of them may
// take the owner's objects with it.
func TestAFollowerNeverDeletesTheOwnersObjects(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		run  func(t *testing.T, l *commitLog)
	}{
		{"truncate before", Options{}, func(t *testing.T, l *commitLog) {
			require.NoError(t, l.TruncateBefore(l.NewestOffset()))
		}},
		{"truncate", Options{}, func(t *testing.T, l *commitLog) {
			require.NoError(t, l.Truncate(1))
		}},
		{"retention", Options{MaxLogBytes: 1, MaxLogMessages: 1}, func(t *testing.T, l *commitLog) {
			require.NoError(t, l.Clean())
		}},
		{"compaction and joins", Options{Compact: true}, func(t *testing.T, l *commitLog) {
			hw := l.HighWatermark()
			_, err := l.CleanWithSpec(CleanSpec{
				Ceiling: At(hw + 1), TombstoneGCBelow: hw + 1,
				JoinBelow: 1 << 20, TierJoinBelow: map[string]int64{defaultTierName: 1 << 20},
			})
			require.NoError(t, err)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l, store := followerOverOwnersTier(t, c.opts)
			before := storeKeys(t, store)
			c.run(t, l)
			require.Equal(t, before, storeKeys(t, store))
		})
	}
}

// Tier retention is the one path that deletes on purpose, so it is the one most
// likely to forget whose objects it is deleting.
func TestAFollowerAppliesNoTierRetention(t *testing.T) {
	owner, store, last := readOnlyFixture(t, false)
	_, err := owner.OffloadBefore(last)
	require.NoError(t, err)
	tiers := oneTierReadOnly(store, true)
	tiers[0].MaxBytes = 1
	follower, cleanup := setupWithOptions(t, Options{
		Path: filepath.Join(tempDir(t), "f"), MaxSegmentBytes: 64, Tiers: tiers,
		DisableAutoClean: true,
	})
	defer cleanup()
	before := storeKeys(t, store)
	require.NoError(t, follower.Clean())
	require.Equal(t, before, storeKeys(t, store))
}
