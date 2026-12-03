package rtc

import (
	"sync"
	"sync/atomic"

	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
)

// ResponseSink 借鉴 livekit-server pkg/routing.MessageSink，将 Participant 与底层 WebSocket 连接生命周期解耦
type ResponseSink interface {
	ConnectionID() string
	WriteResponse(resp *protocol.SignalResponse) error
	Close()
}

const historyRingCap = 128

// SequencedDispatcher 为发往客户端的所有信令分配单调递增 seqId 并维护环形重放队列，支撑闪断无损 SyncState
type SequencedDispatcher struct {
	mu      sync.RWMutex
	sink    ResponseSink
	seqGen  atomic.Uint64
	history []*protocol.SignalResponse
}

func NewSequencedDispatcher(initialSink ResponseSink) *SequencedDispatcher {
	return &SequencedDispatcher{
		sink:    initialSink,
		history: make([]*protocol.SignalResponse, 0, historyRingCap),
	}
}

func (d *SequencedDispatcher) Send(resp *protocol.SignalResponse) {
	seq := d.seqGen.Add(1)
	resp.SeqID = seq

	// Pong 心跳响应不占用重连历史队列槽位
	isEphemeral := resp.Pong != nil

	d.mu.Lock()
	if !isEphemeral {
		if len(d.history) >= historyRingCap {
			copy(d.history, d.history[1:])
			d.history[len(d.history)-1] = resp
		} else {
			d.history = append(d.history, resp)
		}
	}
	sink := d.sink
	d.mu.Unlock()

	if sink != nil {
		_ = sink.WriteResponse(resp)
	}
}

// SwapSink 断网重连时原子替换底层 WebSocket Sink，关闭旧连接并返回旧句柄
func (d *SequencedDispatcher) SwapSink(newSink ResponseSink) ResponseSink {
	d.mu.Lock()
	old := d.sink
	d.sink = newSink
	d.mu.Unlock()
	if old != nil && (newSink == nil || old.ConnectionID() != newSink.ConnectionID()) {
		old.Close()
	}
	return old
}

func (d *SequencedDispatcher) DetachIfMatch(connID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.sink != nil && d.sink.ConnectionID() == connID {
		d.sink = nil
		return true
	}
	return false
}

// ReplaySince 重放客户端断线期间遗漏的信令帧 (seqId > lastReceivedSeq)
func (d *SequencedDispatcher) ReplaySince(lastReceivedSeq uint64) {
	d.mu.RLock()
	sink := d.sink
	var pending []*protocol.SignalResponse
	for _, item := range d.history {
		if item.SeqID > lastReceivedSeq {
			pending = append(pending, item)
		}
	}
	d.mu.RUnlock()

	if sink == nil {
		return
	}
	for _, item := range pending {
		_ = sink.WriteResponse(item)
	}
}

func (d *SequencedDispatcher) Close() {
	d.mu.Lock()
	old := d.sink
	d.sink = nil
	d.history = nil
	d.mu.Unlock()
	if old != nil {
		old.Close()
	}
}
