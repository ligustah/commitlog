package commitlog

import (
	"sync"
	"time"
)

// tickTimer runs a log's periodic work on a timer that re-arms itself once each
// run returns, so a log waiting for its next tick holds no goroutine and a run
// never overlaps the one before it.
type tickTimer struct {
	mu       sync.Mutex
	timer    *time.Timer
	interval time.Duration
	next     func()
	tick     func()
	stopped  bool
	running  bool
	idle     chan struct{} // closed when a run that outlived stop returns
}

// startTickTimer runs first after delay, then tick every interval after the
// previous run returns.
func startTickTimer(delay, interval time.Duration, first, tick func()) *tickTimer {
	t := &tickTimer{interval: interval, next: first, tick: tick, idle: make(chan struct{})}
	t.mu.Lock()
	t.timer = time.AfterFunc(delay, t.fire)
	t.mu.Unlock()
	return t
}

func (t *tickTimer) fire() {
	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return
	}
	t.running = true
	run := t.next
	t.next = t.tick
	t.mu.Unlock()

	run()

	t.mu.Lock()
	defer t.mu.Unlock()
	t.running = false
	if t.stopped {
		close(t.idle)
		return
	}
	t.timer.Reset(t.interval)
}

// stop guarantees no run starts after it returns. It does not wait for a run in
// flight; wait does.
func (t *tickTimer) stop() {
	t.mu.Lock()
	t.stopped = true
	t.timer.Stop()
	t.mu.Unlock()
}

// wait returns once no run is in flight. Only meaningful after stop.
func (t *tickTimer) wait() {
	t.mu.Lock()
	running := t.running
	t.mu.Unlock()
	if running {
		<-t.idle
	}
}
