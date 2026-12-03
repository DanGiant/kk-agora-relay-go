package bridge

import (
	"math/rand/v2"
	"sync"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/pool"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

const mixedStreamUID = "mixed"

// AudioDownlinkManager 管理单聊/多聊独立远端音轨或大房间混音单轨下行管线
type AudioDownlinkManager struct {
	host         SubscriberHost
	audioMixMode bool

	mu      sync.RWMutex
	closed  bool
	workers map[string]*remoteAudioWorker
}

func NewAudioDownlinkManager(host SubscriberHost, audioMixMode bool) *AudioDownlinkManager {
	m := &AudioDownlinkManager{
		host:         host,
		audioMixMode: audioMixMode,
		workers:      make(map[string]*remoteAudioWorker),
	}
	if audioMixMode {
		// 大房间混音单轨模式：入会即挂载唯一 1 条常驻下行音轨，远端成员进出零音频重协商
		_, _ = m.getOrCreateWorker(mixedStreamUID)
	}
	return m
}

// HandlePCM10ms 接收声网 Cgo 回调深拷贝后的 10ms PCM 帧（非阻塞投递至对应远端发送协程）
func (m *AudioDownlinkManager) HandlePCM10ms(frame agora.PCM10msAudioFrame) {
	uid := frame.RemoteUID
	if m.audioMixMode || uid == "" {
		uid = mixedStreamUID
	}
	w, ok := m.getOrCreateWorker(uid)
	if !ok {
		pool.PutPCMBuffer(frame.Data)
		return
	}
	select {
	case w.pcmCh <- frame:
	default:
		pool.PutPCMBuffer(frame.Data)
		metrics.CgoCallbackDropsTotal.WithLabelValues("audio_pcm").Inc()
	}
}

// PushDirectOpusFrame 预留 L0 Opus 编码帧直封 RTP 快速入口（当底层流已为标准 Opus 裸帧时跳过 libopus 编码）
func (m *AudioDownlinkManager) PushDirectOpusFrame(remoteUID string, opusPayload []byte, samples uint32) {
	w, ok := m.getOrCreateWorker(remoteUID)
	if !ok {
		return
	}
	w.writeOpusRTP(opusPayload, samples, false)
}

func (m *AudioDownlinkManager) RemovePeer(remoteUID string) {
	if m.audioMixMode {
		return
	}
	m.mu.Lock()
	w, ok := m.workers[remoteUID]
	if ok {
		delete(m.workers, remoteUID)
	}
	m.mu.Unlock()
	if ok {
		w.close()
	}
}

func (m *AudioDownlinkManager) ActiveTrackCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.workers)
}

func (m *AudioDownlinkManager) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	list := make([]*remoteAudioWorker, 0, len(m.workers))
	for _, w := range m.workers {
		list = append(list, w)
	}
	clear(m.workers)
	m.mu.Unlock()

	for _, w := range list {
		w.close()
	}
}

func (m *AudioDownlinkManager) getOrCreateWorker(uid string) (*remoteAudioWorker, bool) {
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, false
	}
	if w, ok := m.workers[uid]; ok {
		m.mu.RUnlock()
		return w, true
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false
	}
	if w, ok := m.workers[uid]; ok {
		return w, true
	}

	track, err := webrtc.NewTrackLocalStaticRTP(
		webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeOpus,
			ClockRate:   48000,
			Channels:    2,
			SDPFmtpLine: "minptime=10;useinbandfec=1;usedtx=1",
		},
		protocol.PackTrackID(uid, protocol.TrackTypeAudio),
		protocol.PackStreamID(uid),
	)
	if err != nil {
		return nil, false
	}
	enc, err := NewOpusEncoder()
	if err != nil {
		return nil, false
	}
	if err := m.host.AddDownlinkTrack(track, nil); err != nil {
		enc.Close()
		return nil, false
	}

	w := &remoteAudioWorker{
		uid:       uid,
		host:      m.host,
		rtpTrack:  track,
		encoder:   enc,
		seqNum:    uint16(rand.Uint32()),
		timestamp: rand.Uint32(),
		pcmCh:     make(chan agora.PCM10msAudioFrame, 16),
		stopCh:    make(chan struct{}),
	}
	m.workers[uid] = w
	metrics.MediaTracksTotal.WithLabelValues("downlink", "audio", "l2_transcode").Inc()
	go w.loop()
	return w, true
}

type remoteAudioWorker struct {
	uid       string
	host      SubscriberHost
	rtpTrack  *webrtc.TrackLocalStaticRTP
	encoder   OpusEncoder
	writeMu   sync.Mutex
	seqNum    uint16
	timestamp uint32
	pcmCh     chan agora.PCM10msAudioFrame
	stopCh    chan struct{}
	closeOnce sync.Once
}

func (w *remoteAudioWorker) loop() {
	defer func() {
		w.encoder.Close()
		metrics.MediaTracksTotal.WithLabelValues("downlink", "audio", "l2_transcode").Dec()
	}()

	pcm20ms := make([]byte, 0, 1920) // 2 × 10ms (960B) = 20ms (1920B)
	opusOut := make([]byte, 512)
	var lastRecv time.Time

	for {
		select {
		case <-w.stopCh:
			return
		case frame := <-w.pcmCh:
			now := time.Now()
			talkspurtStart := !lastRecv.IsZero() && now.Sub(lastRecv) > 120*time.Millisecond
			if talkspurtStart {
				// 远端从静音恢复说话：丢弃残留半帧并对齐时间戳间隔
				pcm20ms = pcm20ms[:0]
				missedSamples := uint32(now.Sub(lastRecv).Milliseconds() * 48)
				w.writeMu.Lock()
				w.timestamp += missedSamples
				w.writeMu.Unlock()
			}
			lastRecv = now

			pcm20ms = append(pcm20ms, frame.Data...)
			pool.PutPCMBuffer(frame.Data)

			for len(pcm20ms) >= 1920 {
				n, err := w.encoder.EncodePCM20ms(pcm20ms[:1920], opusOut)
				if err == nil && n > 0 {
					w.writeOpusRTP(opusOut[:n], 960, talkspurtStart)
					talkspurtStart = false
				}
				pcm20ms = append(pcm20ms[:0], pcm20ms[1920:]...)
			}
		}
	}
}

func (w *remoteAudioWorker) writeOpusRTP(payload []byte, sampleStep uint32, marker bool) {
	w.writeMu.Lock()
	w.seqNum++
	w.timestamp += sampleStep
	pkt := rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			Marker:         marker,
			SequenceNumber: w.seqNum,
			Timestamp:      w.timestamp,
		},
		Payload: payload,
	}
	w.writeMu.Unlock()

	_ = w.rtpTrack.WriteRTP(&pkt)
}

func (w *remoteAudioWorker) close() {
	w.closeOnce.Do(func() {
		close(w.stopCh)
		w.host.RemoveDownlinkTrack(w.rtpTrack)
		for {
			select {
			case f := <-w.pcmCh:
				pool.PutPCMBuffer(f.Data)
			default:
				return
			}
		}
	})
}
