package commitlog

import (
	stderrors "errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// stallFirstHWWrite makes the next high-watermark write block until release,
// standing in for a MoveFileEx the OS has stalled: one syscall, already issued,
// that nothing can cancel. It returns once that write is in flight.
func stallFirstHWWrite(t *testing.T, l *commitLog) (release func()) {
	entered, release, _ := installHWWriteStall(t, l)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the checkpoint tick never wrote")
	}
	return release
}

// installHWWriteStall stalls the first high-watermark write until release and
// counts every write. entered closes when the first write is in flight.
func installHWWriteStall(t *testing.T, l *commitLog) (entered <-chan struct{}, release func(), writes *atomic.Int32) {
	in := make(chan struct{})
	unblock := make(chan struct{})
	writes = new(atomic.Int32)
	l.cpMu.Lock()
	real := l.writeHWFile
	l.writeHWFile = func(path string, r io.Reader, budget time.Duration) error {
		if writes.Add(1) == 1 {
			close(in)
			<-unblock
		}
		return real(path, r, budget)
	}
	l.cpMu.Unlock()
	var once bool
	release = func() {
		if !once {
			once = true
			close(unblock)
		}
	}
	t.Cleanup(release)
	return in, release, writes
}

func stallableLog(t *testing.T, path string) *commitLog {
	restore := closeWaitBudget
	closeWaitBudget = 200 * time.Millisecond
	t.Cleanup(func() { closeWaitBudget = restore })

	l, err := New(Options{
		Path:                 path,
		MaxSegmentBytes:      4096,
		HWCheckpointInterval: 5 * time.Millisecond,
		DisableAutoClean:     true,
	})
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		_, err := l.Append([]*Message{{Value: []byte("v")}})
		require.NoError(t, err)
	}
	l.SetHighWatermark(1)
	return l.(*commitLog)
}

func returnsWithin(t *testing.T, d time.Duration, what string, fn func() error) error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		t.Fatalf("%s waited out a checkpoint write the OS stalled", what)
		return nil
	}
}

func TestCloseDoesNotWaitOutAStalledCheckpoint(t *testing.T) {
	path := tempDir(t)
	l := stallableLog(t, path)
	release := stallFirstHWWrite(t, l)
	l.SetHighWatermark(2)

	require.NoError(t, returnsWithin(t, 5*time.Second, "Close", l.Close))

	_, err := New(Options{Path: path, MaxSegmentBytes: 4096})
	require.ErrorIs(t, err, ErrLogLocked,
		"the directory must stay claimed while a write of ours can still land in it")

	release()
	var reopened CommitLog
	require.Eventually(t, func() bool {
		reopened, err = New(Options{Path: path, MaxSegmentBytes: 4096, DisableAutoClean: true})
		return err == nil
	}, 10*time.Second, 10*time.Millisecond, "the directory is given back once the write lands: %v", err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.Equal(t, int64(2), reopened.HighWatermark(),
		"Close's checkpoint lands after the stalled one, never under it")
}

// A second Close that arrives while the first is writing must not write a
// checkpoint of its own: the first would return while that write could still
// land in a directory it had given back.
func TestConcurrentClosesWriteTheCheckpointOnce(t *testing.T) {
	l, err := New(Options{
		Path:                 tempDir(t),
		MaxSegmentBytes:      4096,
		HWCheckpointInterval: time.Hour,
		DisableAutoClean:     true,
	})
	require.NoError(t, err)
	cl := l.(*commitLog)
	entered, release, writes := installHWWriteStall(t, cl)

	first := make(chan error, 1)
	go func() { first <- l.Close() }()
	<-entered
	second := make(chan error, 1)
	go func() { second <- l.Close() }()
	time.Sleep(100 * time.Millisecond)
	release()

	require.NoError(t, returnsWithin(t, 5*time.Second, "the first Close", func() error { return <-first }))
	require.NoError(t, returnsWithin(t, 5*time.Second, "the second Close", func() error { return <-second }))
	require.Equal(t, int32(1), writes.Load())
}

func TestAStalledCheckpointDoesNotHoldTheWatermark(t *testing.T) {
	l := stallableLog(t, tempDir(t))
	release := stallFirstHWWrite(t, l)

	returnsWithin(t, 5*time.Second, "SetHighWatermark", func() error {
		l.SetHighWatermark(2)
		return nil
	})
	release()
	require.NoError(t, l.Close())
}

func TestADiscardingCloseLandsItsMarkerAfterAStalledCheckpoint(t *testing.T) {
	path := tempDir(t)
	l := stallableLog(t, path)
	release := stallFirstHWWrite(t, l)

	require.NoError(t, returnsWithin(t, 5*time.Second, "CloseDiscarding", l.CloseDiscarding))

	release()
	var err error
	require.Eventually(t, func() bool {
		var reopened CommitLog
		reopened, err = New(Options{Path: path, MaxSegmentBytes: 4096, DisableAutoClean: true})
		if err == nil {
			_ = reopened.Close()
			return true
		}
		return !stderrors.Is(err, ErrLogLocked)
	}, 10*time.Second, 10*time.Millisecond)
	require.ErrorIs(t, err, ErrLogDiscarded,
		"the stalled checkpoint must land before the marker, never over it")
}
