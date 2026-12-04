package commitlog

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// An owner that offloaded keeps each segment's index locally. If a later owner
// republishes the same base offsets over objects with different bytes — its own
// compaction, say — the first owner's index describes positions in an object
// the manifest no longer names. Reopened, it must serve the new objects' records
// rather than read them through the old positions.
func TestAReopenedOwnerDoesNotReadANewObjectThroughItsOldIndex(t *testing.T) {
	root := tempDir(t)
	store, err := NewFileSegmentStore(filepath.Join(root, "store"))
	require.NoError(t, err)

	batch := func(b, size int) []*Message {
		var ms []*Message
		for i := 0; i < 3; i++ {
			ms = append(ms, &Message{
				Key:   []byte(fmt.Sprintf("k%d-%d", b, i)),
				Value: []byte(strings.Repeat("v", size)),
			})
		}
		return ms
	}
	// Each segment holds three batches and ends with the same one in both logs,
	// so the index's last entry lands on the same record either way and the
	// existing check on it passes. Only the first two batches swap places.
	const small, big = 10, 90
	scratch, cleanup := setupWithOptions(t, Options{Path: filepath.Join(root, "scratch"), BlockFormat: BlockFormatVersion})
	_, err = scratch.Append(batch(0, small))
	require.NoError(t, err)
	_, err = scratch.Append(batch(1, big))
	require.NoError(t, err)
	maxBytes := scratch.activeSegment().Position() + 1
	cleanup()

	open := func(name string, tiers []Tier) *commitLog {
		l, err := New(Options{
			Path: filepath.Join(root, name), MaxSegmentBytes: maxBytes, BlockFormat: BlockFormatVersion,
			Tiers: tiers, DisableAutoClean: true,
		})
		require.NoError(t, err)
		return l.(*commitLog)
	}
	fill := func(l *commitLog, sizes ...int) int64 {
		var last int64
		for b := 0; b < 18; b++ {
			offs, err := l.Append(batch(b, sizes[b%3]))
			require.NoError(t, err)
			last = offs[len(offs)-1]
		}
		l.SetHighWatermark(last)
		return last
	}

	first := open("first", oneTier(store))
	last := fill(first, small, big, small)
	_, err = first.OffloadBefore(last)
	require.NoError(t, err)
	require.NoError(t, first.Close())

	// Its own store, so it publishes its own objects rather than adopting the
	// first log's: what the first log reopens over is a manifest naming the same
	// base offsets under keys its indexes were not built from.
	republished, err := NewFileSegmentStore(filepath.Join(root, "republished"))
	require.NoError(t, err)
	second := open("second", oneTier(republished))
	fill(second, big, small, small)
	_, err = second.OffloadBefore(last)
	require.NoError(t, err)
	tier, err := second.TierManifest()
	require.NoError(t, err)
	require.NotEmpty(t, tier)
	tierEnd := tier[len(tier)-1].LastOffset
	want := map[int64]string{}
	for off, v := range readFrom(t, second) {
		if off <= tierEnd {
			want[off] = v
		}
	}
	require.NoError(t, second.Close())

	reopened := open("first", oneTierReadOnly(republished, true))
	defer reopened.Close()
	// Each offset by seeking to it, which is what consults the index; a scan from
	// the start walks the object's own frames and never asks.
	for off, v := range want {
		r, err := reopened.NewReader(From(off), Uncommitted())
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		msg, got, _, _, err := r.ReadMessage(ctx, make([]byte, HeaderBufferLen))
		cancel()
		require.NoError(t, err, "offset %d", off)
		require.Equal(t, off, got)
		require.Equal(t, v, string(SerializedMessage(msg).Value()), "offset %d", off)
	}
}
