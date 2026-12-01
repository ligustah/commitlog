package commitlog

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAnIdleLogParksNoGoroutine(t *testing.T) {
	const logs = 200
	before := runtime.NumGoroutine()
	for i := range logs {
		l, cleanup := setupWithOptions(t, Options{Path: tempDir(t), MaxSegmentBytes: 4096})
		defer cleanup()
		_, err := l.Append([]*Message{{Value: []byte("v")}})
		require.NoError(t, err, "log %d", i)
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine()-before < logs/10 },
		5*time.Second, 10*time.Millisecond,
		"%d idle logs hold goroutines waiting for their next tick", logs)
}

func TestATickNeverOverlapsAndNoneStartsAfterStop(t *testing.T) {
	var running, overlaps, runs atomic.Int32
	release := make(chan struct{})
	tick := func() {
		if running.Add(1) > 1 {
			overlaps.Add(1)
		}
		if runs.Add(1) == 3 {
			<-release
		}
		running.Add(-1)
	}
	tt := startTickTimer(0, time.Microsecond, tick, tick)
	require.Eventually(t, func() bool { return runs.Load() >= 3 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int32(3), runs.Load(), "a tick started while the previous one was running")

	tt.stop()
	waited := make(chan struct{})
	go func() { tt.wait(); close(waited) }()
	select {
	case <-waited:
		t.Fatal("wait returned while a tick was still running")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	<-waited

	time.Sleep(20 * time.Millisecond)
	require.Equal(t, int32(3), runs.Load(), "a tick started after stop")
	require.Zero(t, overlaps.Load(), "a tick started while the previous one was running")
}
