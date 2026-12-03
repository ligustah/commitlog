package commitlog

import (
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func countHWWrites(l *commitLog) *atomic.Int32 {
	writes := new(atomic.Int32)
	l.cpMu.Lock()
	real := l.writeHWFile
	l.writeHWFile = func(path string, r io.Reader, budget time.Duration) error {
		writes.Add(1)
		return real(path, r, budget)
	}
	l.cpMu.Unlock()
	return writes
}

func countCheckpointSyncs(l *commitLog) *atomic.Int32 {
	syncs := new(atomic.Int32)
	l.mu.Lock()
	real := l.syncBacking
	l.syncBacking = func(b segmentBacking) error {
		syncs.Add(1)
		return real(b)
	}
	l.mu.Unlock()
	return syncs
}

func tickingLog(t *testing.T, path string) (*commitLog, *atomic.Int32) {
	l, err := New(Options{
		Path:                 path,
		MaxSegmentBytes:      4096,
		HWCheckpointInterval: 5 * time.Millisecond,
		DisableAutoClean:     true,
	})
	require.NoError(t, err)
	cl := l.(*commitLog)
	writes := countHWWrites(cl)
	cl.cpMu.Lock()
	defer cl.cpMu.Unlock()
	for range 3 {
		_, err := l.Append([]*Message{{Value: []byte("v")}})
		require.NoError(t, err)
	}
	l.SetHighWatermark(2)
	return cl, writes
}

func settledWrites(t *testing.T, writes *atomic.Int32, atLeast int32) int32 {
	require.Eventually(t, func() bool { return writes.Load() >= atLeast },
		5*time.Second, time.Millisecond, "the tick never checkpointed")
	time.Sleep(100 * time.Millisecond)
	return writes.Load()
}

func hwOnDisk(t *testing.T, path string) string {
	b, err := ReadFileWithRetry(filepath.Join(path, hwFileName))
	require.NoError(t, err)
	return string(b)
}

func TestAnIdleLogDoesNotRewriteItsCheckpoint(t *testing.T) {
	path := tempDir(t)
	l, writes := tickingLog(t, path)
	n := settledWrites(t, writes, 1)
	syncs := countCheckpointSyncs(l)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, n, writes.Load(), "an unchanged watermark was written again")
	require.Zero(t, syncs.Load(), "an idle log was synced")
	require.Equal(t, "2", hwOnDisk(t, path))

	_, err := l.Append([]*Message{{Value: []byte("v")}})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return syncs.Load() > 0 },
		5*time.Second, time.Millisecond, "a record appended since the last tick was not synced")
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, n, writes.Load(), "a record above the watermark changes nothing the checkpoint says")
	require.Equal(t, int32(1), syncs.Load(), "the appended record was synced again")

	l.SetHighWatermark(3)
	require.Eventually(t, func() bool { return hwOnDisk(t, path) == "3" },
		5*time.Second, time.Millisecond)
	require.NoError(t, l.Close())
}

// The generation, not the value, decides: a watermark cut by a truncation and
// raised back to the same number describes records the last checkpoint never
// synced.
func TestAWatermarkBackAtTheSameValueIsCheckpointedAgain(t *testing.T) {
	l, writes := tickingLog(t, tempDir(t))
	n := settledWrites(t, writes, 1)

	l.cpMu.Lock()
	require.NoError(t, l.Truncate(1))
	for range 2 {
		_, err := l.Append([]*Message{{Value: []byte("w")}})
		require.NoError(t, err)
	}
	l.SetHighWatermark(2)
	l.cpMu.Unlock()
	require.Equal(t, n+1, settledWrites(t, writes, n+1))
	require.NoError(t, l.Close())
}

func TestCloseDoesNotRewriteAnUnchangedCheckpoint(t *testing.T) {
	path := tempDir(t)
	l, writes := tickingLog(t, path)
	n := settledWrites(t, writes, 1)

	require.NoError(t, l.Close())
	require.Equal(t, n, writes.Load())

	reopened, err := New(Options{Path: path, MaxSegmentBytes: 4096, DisableAutoClean: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.Equal(t, int64(2), reopened.HighWatermark())
}

func TestCloseWritesAWatermarkTheTickHasNotCaughtUpWith(t *testing.T) {
	path := tempDir(t)
	l, writes := tickingLog(t, path)
	settledWrites(t, writes, 1)
	l.cpMu.Lock()
	l.SetHighWatermark(3)
	closed := make(chan error, 1)
	go func() { closed <- l.Close() }()
	time.Sleep(20 * time.Millisecond)
	l.cpMu.Unlock()
	require.NoError(t, <-closed)
	require.Equal(t, "3", hwOnDisk(t, path))
}

func TestAReopenedLogDoesNoCheckpointIOUntilSomethingChanges(t *testing.T) {
	path := tempDir(t)
	l, writes := tickingLog(t, path)
	settledWrites(t, writes, 1)
	require.NoError(t, l.Close())

	reopened, err := New(Options{Path: path, MaxSegmentBytes: 4096, HWCheckpointInterval: time.Hour, DisableAutoClean: true})
	require.NoError(t, err)
	cl := reopened.(*commitLog)
	writes = countHWWrites(cl)
	syncs := countCheckpointSyncs(cl)
	require.NoError(t, cl.checkpointHW(tickWriteRetryBudget))
	require.Zero(t, writes.Load(), "an unchanged checkpoint was rewritten")
	require.Zero(t, syncs.Load(), "an unchanged log was synced")

	_, err = reopened.Append([]*Message{{Value: []byte("v")}})
	require.NoError(t, err)
	reopened.SetHighWatermark(3)
	require.NoError(t, cl.checkpointHW(tickWriteRetryBudget))
	require.Equal(t, int32(1), writes.Load())
	require.Equal(t, int32(1), syncs.Load())
	require.NoError(t, reopened.Close())
	require.Equal(t, "3", hwOnDisk(t, path))
}

func TestAReopenedLogRewritesACheckpointOpenClamped(t *testing.T) {
	path := tempDir(t)
	l, writes := tickingLog(t, path)
	settledWrites(t, writes, 1)
	require.NoError(t, l.Close())
	require.NoError(t, os.WriteFile(filepath.Join(path, hwFileName), []byte("40"), 0o644))

	reopened, err := New(Options{Path: path, MaxSegmentBytes: 4096, HWCheckpointInterval: time.Hour, DisableAutoClean: true})
	require.NoError(t, err)
	cl := reopened.(*commitLog)
	require.NoError(t, cl.checkpointHW(tickWriteRetryBudget))
	require.Equal(t, "2", hwOnDisk(t, path))
	require.NoError(t, reopened.Close())
}

func holdEveryTickSlot() (release func()) {
	for range cap(tickCheckpointSlots) {
		tickCheckpointSlots <- struct{}{}
	}
	return func() {
		for range cap(tickCheckpointSlots) {
			<-tickCheckpointSlots
		}
	}
}

func TestATickWaitsForAFreeSlotBeforeItsIO(t *testing.T) {
	release := holdEveryTickSlot()
	l, writes := tickingLog(t, tempDir(t))
	syncs := countCheckpointSyncs(l)
	time.Sleep(200 * time.Millisecond)
	require.Zero(t, writes.Load(), "a tick wrote with every slot taken")
	require.Zero(t, syncs.Load(), "a tick synced with every slot taken")

	release()
	settledWrites(t, writes, 1)
	require.NoError(t, l.Close())
}

func TestAnIdleTickTakesNoSlot(t *testing.T) {
	path := tempDir(t)
	l, writes := tickingLog(t, path)
	settledWrites(t, writes, 1)
	require.NoError(t, l.Close())
	reopened, err := New(Options{Path: path, MaxSegmentBytes: 4096, HWCheckpointInterval: time.Hour, DisableAutoClean: true})
	require.NoError(t, err)
	cl := reopened.(*commitLog)
	t.Cleanup(func() { _ = reopened.Close() })

	release := holdEveryTickSlot()
	defer release()
	ticked := make(chan struct{})
	go func() {
		cl.checkpointHWTick()
		close(ticked)
	}()
	select {
	case <-ticked:
	case <-time.After(5 * time.Second):
		t.Fatal("an idle tick waited for a slot")
	}
}

func TestCloseIsNotHeldByATickWaitingForASlot(t *testing.T) {
	path := tempDir(t)
	release := holdEveryTickSlot()
	defer release()
	l, _ := tickingLog(t, path)
	time.Sleep(50 * time.Millisecond)

	closed := make(chan error, 1)
	go func() { closed <- l.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited on a tick that was waiting for a slot")
	}
	require.Equal(t, "2", hwOnDisk(t, path))
}

func TestTheFirstCheckpointWaitsHalfAnInterval(t *testing.T) {
	const interval = 400 * time.Millisecond
	opened := time.Now()
	l, err := New(Options{
		Path:                 tempDir(t),
		MaxSegmentBytes:      4096,
		HWCheckpointInterval: interval,
		DisableAutoClean:     true,
	})
	require.NoError(t, err)
	cl := l.(*commitLog)
	first := make(chan time.Time, 1)
	cl.cpMu.Lock()
	real := cl.writeHWFile
	cl.writeHWFile = func(path string, r io.Reader, budget time.Duration) error {
		select {
		case first <- time.Now():
		default:
		}
		return real(path, r, budget)
	}
	cl.cpMu.Unlock()

	select {
	case at := <-first:
		require.GreaterOrEqual(t, at.Sub(opened), interval/2)
	case <-time.After(5 * time.Second):
		t.Fatal("the first checkpoint never came")
	}
	require.NoError(t, l.Close())
}
