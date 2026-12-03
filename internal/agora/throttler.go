package agora

import (
	"sync"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
)

const minIntraInterval = time.Second

type remoteIntraState struct {
	lastSent time.Time
	pending  bool
	timer    *time.Timer
}

// IntraRequestThrottler 针对声网 SendIntraRequest 最小生效间隔为 1 秒的限制，
// 按 remoteUID 维护尾部补发节流器（Trailing-Edge Throttler）。
type IntraRequestThrottler struct {
	mu      sync.Mutex
	closed  bool
	states  map[string]*remoteIntraState
	sendFn  func(remoteUID string)
}

func NewIntraRequestThrottler(sendFn func(remoteUID string)) *IntraRequestThrottler {
	return &IntraRequestThrottler{
		states: make(map[string]*remoteIntraState),
		sendFn: sendFn,
	}
}

func (t *IntraRequestThrottler) Request(remoteUID string) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	st, ok := t.states[remoteUID]
	if !ok {
		st = &remoteIntraState{}
		t.states[remoteUID] = st
	}

	now := time.Now()
	elapsed := now.Sub(st.lastSent)
	if elapsed >= minIntraInterval {
		st.lastSent = now
		st.pending = false
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		t.mu.Unlock()
		t.sendFn(remoteUID)
		return
	}

	// 距上次发送未满 1 秒：合并请求并在满 1 秒时刻自动补发一次
	metrics.PLIThrottledTotal.Inc()
	if st.pending {
		t.mu.Unlock()
		return
	}
	st.pending = true
	wait := minIntraInterval - elapsed
	uidCopy := remoteUID
	st.timer = time.AfterFunc(wait, func() {
		t.fireTrailing(uidCopy)
	})
	t.mu.Unlock()
}

func (t *IntraRequestThrottler) fireTrailing(remoteUID string) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	st, ok := t.states[remoteUID]
	if !ok || !st.pending {
		t.mu.Unlock()
		return
	}
	st.pending = false
	st.lastSent = time.Now()
	st.timer = nil
	t.mu.Unlock()

	t.sendFn(remoteUID)
}

func (t *IntraRequestThrottler) RemovePeer(remoteUID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if st, ok := t.states[remoteUID]; ok {
		if st.timer != nil {
			st.timer.Stop()
		}
		delete(t.states, remoteUID)
	}
}

func (t *IntraRequestThrottler) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	for _, st := range t.states {
		if st.timer != nil {
			st.timer.Stop()
		}
	}
	clear(t.states)
}
