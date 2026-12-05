package commitlog

import (
	"testing"

	"github.com/ligustah/commitlog/compress"
	"github.com/stretchr/testify/require"
)

func frameOffsets(ms []byte) []int64 {
	var offs []int64
	for _, e := range entriesForMessageSet(0, ms) {
		offs = append(offs, e.Offset)
	}
	return offs
}

func offsetRange(from, to int64) []int64 {
	var offs []int64
	for o := from; o <= to; o++ {
		offs = append(offs, o)
	}
	return offs
}

func TestReadBlocksThroughWithholdsABlockThatStraddlesTheBound(t *testing.T) {
	src, cleanup := blockLog(t, compress.Snappy)
	defer cleanup()
	appendBatches(t, src, 40, 40, 40)

	for _, tc := range []struct {
		through int64
		last    []int64
	}{
		{through: 119, last: []int64{39, 79, 119}},
		{through: 79, last: []int64{39, 79}},
		{through: 78, last: []int64{39}},
		{through: 39, last: []int64{39}},
		{through: 38, last: nil},
	} {
		head, blocks, err := src.ReadBlocksThrough(0, 1<<20, tc.through)
		require.NoError(t, err)
		require.Empty(t, head)
		var last []int64
		for _, b := range blocks {
			last = append(last, b.LastOffset)
		}
		require.Equal(t, tc.last, last, "through %d", tc.through)
	}
}

func TestReadBlocksThroughCutsTheHeadAtTheBound(t *testing.T) {
	src, cleanup := blockLog(t, compress.Snappy)
	defer cleanup()
	appendBatches(t, src, 40, 40, 40)

	head, blocks, err := src.ReadBlocksThrough(50, 1<<20, 60)
	require.NoError(t, err)
	require.Equal(t, offsetRange(50, 60), frameOffsets(head))
	require.Empty(t, blocks)

	whole, err := src.ReadMessageSet(50, 1<<20)
	require.NoError(t, err)
	require.Equal(t, whole[:len(head)], head, "the head is a prefix of what ReadMessageSet returns")

	head, blocks, err = src.ReadBlocksThrough(50, 1<<20, 118)
	require.NoError(t, err)
	require.Equal(t, offsetRange(50, 79), frameOffsets(head))
	require.Empty(t, blocks)

	head, blocks, err = src.ReadBlocksThrough(50, 1<<20, 119)
	require.NoError(t, err)
	require.Equal(t, offsetRange(50, 79), frameOffsets(head))
	require.Len(t, blocks, 1)
}

func TestReadBlocksThroughCutsALogWithNoCodec(t *testing.T) {
	src, cleanup := setupWithOptions(t, Options{
		Path: tempDir(t), MaxSegmentBytes: 1 << 20, DisableAutoClean: true,
	})
	defer cleanup()
	appendBatches(t, src, 10)

	head, blocks, err := src.ReadBlocksThrough(2, 1<<20, 5)
	require.NoError(t, err)
	require.Empty(t, blocks)
	require.Equal(t, offsetRange(2, 5), frameOffsets(head))

	head, _, err = src.ReadBlocksThrough(2, 1, 5)
	require.NoError(t, err)
	require.Equal(t, []int64{2}, frameOffsets(head), "the first frame still comes back whole")
}

func TestReadBlocksThroughAnswersAnOffsetAboveTheBoundWithNothing(t *testing.T) {
	src, cleanup := blockLog(t, compress.Snappy)
	defer cleanup()
	appendBatches(t, src, 40)

	head, blocks, err := src.ReadBlocksThrough(1000, 1<<20, 999)
	require.NoError(t, err, "past the log's end too: the bound is checked first")
	require.Nil(t, head)
	require.Nil(t, blocks)

	_, _, err = src.ReadBlocksThrough(0, 0, 10)
	require.ErrorIs(t, err, ErrInvalidOptions)
}

func TestAMirrorCappedAtTheBoundEndsByteForByte(t *testing.T) {
	src, cleanupSrc := blockLog(t, compress.Snappy)
	defer cleanupSrc()
	dst, cleanupDst := blockLog(t, compress.Snappy)
	defer cleanupDst()
	appendBatches(t, src, 40, 1, 40, 40, 1)

	next := int64(0)
	for _, through := range []int64{20, 45, 45, 100, src.NewestOffset()} {
		for {
			head, blocks, err := src.ReadBlocksThrough(next, 1<<20, through)
			require.NoError(t, err)
			if len(head) == 0 && len(blocks) == 0 {
				break
			}
			if len(head) > 0 {
				offs, err := dst.AppendMessageSet(head)
				require.NoError(t, err)
				next = offs[len(offs)-1] + 1
			}
			for _, b := range blocks {
				offs, err := dst.AppendBlock(b)
				require.NoError(t, err)
				next = offs[len(offs)-1] + 1
			}
			require.LessOrEqual(t, dst.NewestOffset(), through)
		}
	}
	require.Equal(t, src.NewestOffset(), dst.NewestOffset())
	require.Equal(t, physicalBytes(t, src), physicalBytes(t, dst))
}
