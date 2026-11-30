package commitlog

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"runtime"
	"testing"
	"time"

	"github.com/ligustah/commitlog/compress"
	"github.com/stretchr/testify/require"
)

// residencyLog builds a block-mode log of roughly one ~200 KB block per
// segment, with incompressible values so the raw and decoded buffers are both
// full size.
func residencyLog(t *testing.T, segments int) *commitLog {
	t.Helper()
	l, cleanup := setupWithOptions(t, Options{
		Path:             tempDir(t),
		MaxSegmentBytes:  128 << 10, // below one batch: every append rolls
		Compression:      compress.Zstd,
		DisableAutoClean: true,
	})
	t.Cleanup(cleanup)
	rng := rand.New(rand.NewSource(1))
	for range segments {
		batch := make([]*Message, 100)
		for i := range batch {
			v := make([]byte, 2<<10)
			rng.Read(v)
			batch[i] = &Message{Key: []byte("k"), Value: v}
		}
		_, err := l.Append(batch)
		require.NoError(t, err)
	}
	l.SetHighWatermark(l.NewestOffset())
	require.GreaterOrEqual(t, len(l.segmentsSnapshot()), segments)
	return l
}

func heapAlloc() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// Reading a log end to end must not leave a decoded block resident in every
// segment it passed through. A long-lived process with many quiet logs held
// one raw and one decoded block per open segment, for as long as the log was
// open, and that was most of its heap.
func TestAReadLeavesNoDecodedBlockPerSegment(t *testing.T) {
	const segments = 30
	l := residencyLog(t, segments)
	before := heapAlloc()

	r, err := l.NewReader(From(0))
	require.NoError(t, err)
	hdr := make([]byte, HeaderBufferLen)
	n := 0
	for {
		_, _, _, _, err := r.ReadMessage(context.Background(), hdr)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		n++
	}
	require.Equal(t, segments*100, n)

	retained := int64(heapAlloc()) - int64(before)
	// One ~200 KB block pair per segment would be ~12 MB.
	require.Less(t, retained, int64(2<<20),
		"a finished read must not leave decoded blocks behind in the segments it visited")
	runtime.KeepAlive(r)
	runtime.KeepAlive(l)
}

// A reader that parks holds no decoded block: it may never be read again, and
// a process with many tailing readers would otherwise keep one block each.
func TestAParkedReaderHoldsNoDecodedBlock(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []ReadOption
	}{
		{"committed", []ReadOption{From(0), Follow()}},
		{"uncommitted", []ReadOption{From(0), Uncommitted(), Follow()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := residencyLog(t, 2)
			r, err := l.NewReader(tc.opts...)
			require.NoError(t, err)
			cache := func() *blockCache {
				switch cr := r.ctxReader.(type) {
				case *committedReader:
					return &cr.br.cache
				case *uncommittedReader:
					return &cr.br.cache
				}
				t.Fatalf("unexpected reader %T", r.ctxReader)
				return nil
			}

			hdr := make([]byte, HeaderBufferLen)
			for range 200 {
				_, _, _, _, err := r.ReadMessage(context.Background(), hdr)
				require.NoError(t, err)
			}
			c := cache()
			c.mu.Lock()
			warm := c.data != nil
			c.mu.Unlock()
			require.True(t, warm, "reading block segments must have decoded a block")

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, _, _, _, err = r.ReadMessage(ctx, hdr)
			require.ErrorIs(t, err, context.DeadlineExceeded)

			c.mu.Lock()
			defer c.mu.Unlock()
			require.Nil(t, c.src)
			require.Nil(t, c.data)
			require.Nil(t, c.raw)
		})
	}
}
