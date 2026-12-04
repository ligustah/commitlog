package commitlog

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A reopen rolls nothing, and only a roll used to seal a segment, so every
// segment of a reopened log was unsealed and OffloadBefore refused the first
// one it reached.
func TestAReopenedLogStillOffloads(t *testing.T) {
	dir := tempDir(t)
	store, err := NewFileSegmentStore(filepath.Join(dir, "store"))
	require.NoError(t, err)
	opts := Options{Path: filepath.Join(dir, "log"), MaxSegmentBytes: 64, Tiers: oneTier(store), DisableAutoClean: true}
	l, err := New(opts)
	require.NoError(t, err)
	var last int64
	for i := 0; i < 24; i++ {
		offs, err := l.Append([]*Message{{Key: []byte("k"), Value: []byte("padding value")}})
		require.NoError(t, err)
		last = offs[0]
	}
	l.SetHighWatermark(last)
	require.NoError(t, l.Close())
	l, err = New(opts)
	require.NoError(t, err)
	defer l.Close()
	n, err := l.OffloadBefore(last)
	require.NoError(t, err)
	require.Positive(t, n)
}
