package commitlog

import (
	"bytes"
	"testing"

	"github.com/ligustah/commitlog/compress"
	"github.com/stretchr/testify/require"
)

func atEpoch(ids []identityOf, epoch uint64) []identityOf {
	out := append([]identityOf(nil), ids...)
	for i := range out {
		out[i].leaderEpoch = epoch
	}
	return out
}

// mirrorLog is a log already leading in its own epoch, as a mirror's leader is.
func mirrorLog(t *testing.T, open func(*testing.T, compress.Codec) (*commitLog, func()), epoch uint64) (*commitLog, func()) {
	t.Helper()
	l, cleanup := open(t, compress.Snappy)
	require.NoError(t, l.NewLeaderEpoch(epoch))
	return l, cleanup
}

// A restamped copy holds the source's records under this log's epoch, and a
// replica of it copied through the ordinary paths sees nothing else.
func TestARestampedMessageSetCarriesOnlyThisLogsEpoch(t *testing.T) {
	src, cleanupSrc := blockLog(t, compress.Snappy)
	defer cleanupSrc()
	appendBatches(t, src, 40, 1, 40)
	want := identities(t, src)

	for name, open := range map[string]func(*testing.T, compress.Codec) (*commitLog, func()){
		"block": blockLog,
		"raw": func(t *testing.T, _ compress.Codec) (*commitLog, func()) {
			return setupWithOptions(t, Options{Path: tempDir(t), MaxSegmentBytes: 1 << 20, DisableAutoClean: true})
		},
	} {
		dst, cleanup := mirrorLog(t, open, 7)
		ms, err := src.ReadMessageSet(0, 1<<30)
		require.NoError(t, err)
		given := bytes.Clone(ms)
		offs, err := dst.AppendMessageSetAtEpoch(ms, 7)
		require.NoError(t, err, name)
		require.Len(t, offs, len(want), name)
		require.Equal(t, given, ms, "%s: the caller's bytes are not modified", name)

		require.Equal(t, atEpoch(want, 7), identities(t, dst), name)
		require.Equal(t, readFrom(t, src), readFrom(t, dst), name)
		require.Equal(t, uint64(7), dst.leaderEpochCache.LastLeaderEpoch(), name)

		replica, cleanupReplica := blockLog(t, compress.Zstd)
		replicateBlocks(t, dst, replica, 1<<20)
		require.Equal(t, atEpoch(want, 7), identities(t, replica), name)
		require.Equal(t, uint64(7), replica.leaderEpochCache.LastLeaderEpoch(), name)
		cleanupReplica()
		cleanup()
	}
}

func TestARestampedMessageSetKeepsItsOffsetGaps(t *testing.T) {
	src, cleanupSrc := setupWithOptions(t, Options{Path: tempDir(t), MaxSegmentBytes: 1 << 20, DisableAutoClean: true})
	defer cleanupSrc()
	appendBatches(t, src, 4)
	ms, err := src.ReadMessageSet(0, 1<<20)
	require.NoError(t, err)
	e := entriesForMessageSet(0, ms)
	gapped := append(bytes.Clone(ms[:e[2].Position]), ms[e[3].Position:]...)

	dst, cleanup := mirrorLog(t, blockLog, 2)
	defer cleanup()
	offs, err := dst.AppendMessageSetAtEpoch(gapped, 2)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 3}, offs)
}

func TestARestampRefusesAnOlderEpochAndADamagedHeader(t *testing.T) {
	src, cleanupSrc := blockLog(t, compress.Snappy)
	defer cleanupSrc()
	appendBatches(t, src, 40)
	ms, err := src.ReadMessageSet(0, 1<<30)
	require.NoError(t, err)
	_, blocks, err := src.ReadBlocks(0, 1<<30)
	require.NoError(t, err)

	dst, cleanup := mirrorLog(t, blockLog, 7)
	defer cleanup()

	_, err = dst.AppendMessageSetAtEpoch(ms, 6)
	require.ErrorIs(t, err, ErrMessageSetRefused)
	_, err = dst.AppendBlockAtEpoch(blocks[0], 6)
	require.ErrorIs(t, err, ErrMessageSetRefused)

	damaged := bytes.Clone(ms)
	damaged[timestampPos] ^= 0xff
	_, err = dst.AppendMessageSetAtEpoch(damaged, 7)
	require.ErrorIs(t, err, ErrMessageSetRefused, "a damaged header is refused, not resealed")

	require.Equal(t, int64(-1), dst.NewestOffset(), "nothing was written")
}

func TestARestampedBlockCarriesOnlyThisLogsEpoch(t *testing.T) {
	for name, open := range map[string]func(*testing.T, compress.Codec) (*commitLog, func()){
		"version 2": blockLog,
		"version 3": v3Log,
	} {
		src, cleanupSrc := open(t, compress.Snappy)
		appendBatches(t, src, 40, 1)
		_, err := src.AppendBatch(batchMeta, batchMsgs(40))
		require.NoError(t, err)
		want := identities(t, src)
		_, blocks, err := src.ReadBlocks(0, 1<<30)
		require.NoError(t, err)

		// The batch's block, last and in its log's own format, at a later
		// epoch, which the restamp opens in this log's history as any append
		// would.
		batch := blocks[len(blocks)-1]
		require.Equal(t, name == "version 3", batch.isV3(), name)
		dst, cleanup := mirrorLog(t, open, 7)
		for i, b := range blocks {
			epoch := uint64(7)
			if i == len(blocks)-1 {
				epoch = 9
			}
			given := bytes.Clone(b.Data)
			offs, err := dst.AppendBlockAtEpoch(b, epoch)
			require.NoError(t, err, name)
			require.Equal(t, b.FirstOffset, offs[0], name)
			require.Equal(t, given, b.Data, "%s: the caller's block is not modified", name)
		}
		expect := atEpoch(want, 7)
		for i := range expect {
			if expect[i].offset >= batch.FirstOffset {
				expect[i].leaderEpoch = 9
			}
		}
		require.Equal(t, expect, identities(t, dst), name)
		require.Equal(t, readFrom(t, src), readFrom(t, dst), name)
		require.Equal(t, uint64(9), dst.leaderEpochCache.LastLeaderEpoch(), name)
		last, err := dst.LastOffsetForLeaderEpoch(AtEpoch(7))
		require.NoError(t, err)
		require.Equal(t, batch.FirstOffset-1, last, name)

		replica, cleanupReplica := open(t, compress.Zstd)
		replicateBlocks(t, dst, replica, 1<<20)
		require.Equal(t, expect, identities(t, replica), name)
		cleanupReplica()
		cleanup()
		cleanupSrc()
	}
}
