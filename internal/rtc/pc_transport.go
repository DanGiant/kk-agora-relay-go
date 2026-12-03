package rtc

import (
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
	"github.com/pion/rtcp"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
)

type NegotiateState uint8

const (
	NegotiateStateNone NegotiateState = iota
	NegotiateStateDebounce
	NegotiateStateWaitingAnswer
	NegotiateStateRetry
)

type PCTransportCallbacks struct {
	OnICECandidate          func(target protocol.SignalTarget, candidateInit string)
	OnOffer                 func(offer protocol.SessionDescription)
	OnAnswer                func(answer protocol.SessionDescription)
	OnICEConnected          func(target protocol.SignalTarget)
	OnICEFailed             func(target protocol.SignalTarget)
	OnTrack                 func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver)
	OnDataChannelMessage    func(data []byte)
}

type activeSlot struct {
	transceiver *webrtc.RTPTransceiver
	sender      *webrtc.RTPSender
	mimeKey     string
}

// PCTransport 借鉴 livekit-server pkg/rtc/transport.go：
// 封装单条 pion.PeerConnection，内置防抖重协商状态机、Trickle ICE 前置缓存队列与多聊 Transceiver 槽位回收池。
type PCTransport struct {
	pc               *webrtc.PeerConnection
	target           protocol.SignalTarget
	debounceInterval time.Duration
	cb               PCTransportCallbacks
	createdAt        time.Time
	connectedOnce    sync.Once

	mu                 sync.Mutex
	closed             bool
	negotiateState     NegotiateState
	pendingICERestart  bool
	debounceTimer      *time.Timer
	negotiationSeq     atomic.Uint64
	pendingCandidates  []webrtc.ICECandidateInit
	activeSlots        map[string]*activeSlot
	freeTransceivers   map[string][]*webrtc.RTPTransceiver
	negotiatedCodecs   map[agora.VideoCodecType]webrtc.RTPCodecCapability
	downlinkDataCh     *webrtc.DataChannel
}

func NewPCTransport(
	factory *WebRTCFactory,
	target protocol.SignalTarget,
	iceServers []webrtc.ICEServer,
	debounce time.Duration,
	cb PCTransportCallbacks,
) (*PCTransport, error) {
	pc, err := factory.NewPeerConnection(iceServers)
	if err != nil {
		return nil, err
	}
	if debounce <= 0 {
		debounce = 60 * time.Millisecond
	}

	t := &PCTransport{
		pc:               pc,
		target:           target,
		debounceInterval: debounce,
		cb:               cb,
		createdAt:        time.Now(),
		activeSlots:      make(map[string]*activeSlot),
		freeTransceivers: make(map[string][]*webrtc.RTPTransceiver),
		negotiatedCodecs: defaultSupportedVideoCodecs(),
	}

	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil || t.cb.OnICECandidate == nil {
			return
		}
		raw, err := json.Marshal(c.ToJSON())
		if err == nil {
			t.cb.OnICECandidate(t.target, string(raw))
		}
	})

	pc.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		switch state {
		case webrtc.ICEConnectionStateConnected, webrtc.ICEConnectionStateCompleted:
			t.connectedOnce.Do(func() {
				metrics.ICEConnectDurationMs.WithLabelValues(string(t.target)).Observe(float64(time.Since(t.createdAt).Milliseconds()))
			})
			if t.cb.OnICEConnected != nil {
				t.cb.OnICEConnected(t.target)
			}
		case webrtc.ICEConnectionStateFailed, webrtc.ICEConnectionStateDisconnected:
			if t.cb.OnICEFailed != nil {
				t.cb.OnICEFailed(t.target)
			}
		}
	})

	if target == protocol.SignalTargetPublisher {
		pc.OnTrack(func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
			if t.cb.OnTrack != nil {
				t.cb.OnTrack(track, receiver)
			}
		})
		pc.OnDataChannel(func(dc *webrtc.DataChannel) {
			dc.OnMessage(func(msg webrtc.DataChannelMessage) {
				if t.cb.OnDataChannelMessage != nil && len(msg.Data) > 0 {
					t.cb.OnDataChannelMessage(msg.Data)
				}
			})
		})
	} else {
		// Subscriber PC 预建下行系统控制/数据流 DataChannel，确保初始 JoinResponse Offer 即完成 SCTP + BUNDLE 建连
		ordered := true
		dc, err := pc.CreateDataChannel("_agora_downlink", &webrtc.DataChannelInit{Ordered: &ordered})
		if err == nil {
			t.downlinkDataCh = dc
		}
	}

	return t, nil
}

// CreateInitialSubscriberOffer 生成入会首包 JoinResponse 内嵌的初始 Subscriber Offer
func (t *PCTransport) CreateInitialSubscriberOffer() (*protocol.SessionDescription, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	offer, err := t.pc.CreateOffer(nil)
	if err != nil {
		return nil, err
	}
	if err := t.pc.SetLocalDescription(offer); err != nil {
		return nil, err
	}
	t.negotiateState = NegotiateStateWaitingAnswer
	seq := t.negotiationSeq.Add(1)
	return &protocol.SessionDescription{
		Type:           "offer",
		SDP:            offer.SDP,
		Target:         protocol.SignalTargetSubscriber,
		NegotiationSeq: seq,
	}, nil
}

// HandleRemoteOffer 处理客户端发往 Publisher PC 的 Offer，立即生成 Answer 返回（零 Glare）
func (t *PCTransport) HandleRemoteOffer(offer protocol.SessionDescription) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	err := t.pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer,
		SDP:  offer.SDP,
	})
	if err != nil {
		t.mu.Unlock()
		return err
	}
	t.flushPendingCandidatesLocked()

	answer, err := t.pc.CreateAnswer(nil)
	if err != nil {
		t.mu.Unlock()
		return err
	}
	if err := t.pc.SetLocalDescription(answer); err != nil {
		t.mu.Unlock()
		return err
	}
	t.mu.Unlock()

	if t.cb.OnAnswer != nil {
		t.cb.OnAnswer(protocol.SessionDescription{
			Type:           "answer",
			SDP:            answer.SDP,
			Target:         protocol.SignalTargetPublisher,
			NegotiationSeq: offer.NegotiationSeq,
		})
	}
	return nil
}

// HandleRemoteAnswer 处理客户端对 Subscriber PC Offer 返回的 Answer，并推进防抖重协商状态机
func (t *PCTransport) HandleRemoteAnswer(answer protocol.SessionDescription) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	if err := t.pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer,
		SDP:  answer.SDP,
	}); err != nil {
		t.mu.Unlock()
		return err
	}
	t.flushPendingCandidatesLocked()
	t.updateNegotiatedCodecsLocked(answer.SDP)

	needRetry := t.negotiateState == NegotiateStateRetry || t.pendingICERestart
	t.negotiateState = NegotiateStateNone
	t.mu.Unlock()

	if needRetry {
		t.TriggerNegotiate(false)
	}
	return nil
}

// AddICECandidate 接收 Trickle ICE 候选；若 RemoteDescription 尚未就绪则安全暂存
func (t *PCTransport) AddICECandidate(candidateJSON string) error {
	var init webrtc.ICECandidateInit
	if err := json.Unmarshal([]byte(candidateJSON), &init); err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	if t.pc.RemoteDescription() == nil {
		t.pendingCandidates = append(t.pendingCandidates, init)
		return nil
	}
	return t.pc.AddICECandidate(init)
}

// AddOrReuseTrack 在 Subscriber PC 上挂载下行 TrackLocalStaticRTP（优先复用已回收的同编码空闲 Sender 槽位，或通过 Pion Unified Plan AddTrack 自动复用 inactive Transceiver 防止多聊 SDP 膨胀）
func (t *PCTransport) AddOrReuseTrack(track *webrtc.TrackLocalStaticRTP, onRTCP func([]rtcp.Packet)) error {
	mimeKey := strings.ToLower(track.Codec().MimeType)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}

	var (
		tr     *webrtc.RTPTransceiver
		sender *webrtc.RTPSender
	)
	if poolList := t.freeTransceivers[mimeKey]; len(poolList) > 0 {
		cand := poolList[len(poolList)-1]
		t.freeTransceivers[mimeKey] = poolList[:len(poolList)-1]
		if cand.Sender() != nil {
			if err := cand.Sender().ReplaceTrack(track); err == nil {
				tr = cand
				sender = cand.Sender()
			}
		}
	}

	if sender == nil {
		var err error
		// Pion Unified Plan AddTrack 会优先复用之前 RemoveTrack 置为 inactive 的兼容 Transceiver 槽位
		sender, err = t.pc.AddTrack(track)
		if err != nil {
			t.mu.Unlock()
			return err
		}
		for _, item := range t.pc.GetTransceivers() {
			if item.Sender() == sender {
				tr = item
				break
			}
		}
		go t.readSenderRTCPLoop(sender, track.ID(), onRTCP)
	}

	t.activeSlots[track.ID()] = &activeSlot{
		transceiver: tr,
		sender:      sender,
		mimeKey:     mimeKey,
	}
	t.mu.Unlock()

	t.TriggerNegotiate(false)
	return nil
}

// RemoveAndRecycleTrack 摘除远端轨道并通过 pc.RemoveTrack 将对应 Transceiver 置为 inactive 供后续进房成员复用
func (t *PCTransport) RemoveAndRecycleTrack(track *webrtc.TrackLocalStaticRTP) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	slot, ok := t.activeSlots[track.ID()]
	if !ok {
		t.mu.Unlock()
		return
	}
	delete(t.activeSlots, track.ID())
	if slot.sender != nil {
		_ = t.pc.RemoveTrack(slot.sender)
	}
	t.mu.Unlock()

	t.TriggerNegotiate(false)
}

// TriggerNegotiate 驱动 Subscriber PC 防抖重协商状态机
func (t *PCTransport) TriggerNegotiate(iceRestart bool) {
	if t.target != protocol.SignalTargetSubscriber {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	if iceRestart {
		t.pendingICERestart = true
	}

	switch t.negotiateState {
	case NegotiateStateWaitingAnswer, NegotiateStateRetry:
		// 正在等待客户端上一轮 Answer：仅打标记，待收到 Answer 后立即合并发起下一轮
		t.negotiateState = NegotiateStateRetry
		return
	case NegotiateStateDebounce:
		if iceRestart {
			if t.debounceTimer != nil {
				t.debounceTimer.Stop()
			}
			go t.executeCreateOffer()
		}
		return
	case NegotiateStateNone:
		if iceRestart {
			t.negotiateState = NegotiateStateDebounce
			go t.executeCreateOffer()
			return
		}
		t.negotiateState = NegotiateStateDebounce
		t.debounceTimer = time.AfterFunc(t.debounceInterval, t.executeCreateOffer)
	}
}

func (t *PCTransport) executeCreateOffer() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	if t.pc.SignalingState() != webrtc.SignalingStateStable {
		t.negotiateState = NegotiateStateRetry
		t.mu.Unlock()
		return
	}

	var opts *webrtc.OfferOptions
	if t.pendingICERestart {
		opts = &webrtc.OfferOptions{ICERestart: true}
		t.pendingICERestart = false
	}

	offer, err := t.pc.CreateOffer(opts)
	if err != nil {
		t.negotiateState = NegotiateStateNone
		t.mu.Unlock()
		return
	}
	if err := t.pc.SetLocalDescription(offer); err != nil {
		t.negotiateState = NegotiateStateNone
		t.mu.Unlock()
		return
	}
	t.negotiateState = NegotiateStateWaitingAnswer
	seq := t.negotiationSeq.Add(1)
	t.mu.Unlock()

	if t.cb.OnOffer != nil {
		t.cb.OnOffer(protocol.SessionDescription{
			Type:           "offer",
			SDP:            offer.SDP,
			Target:         protocol.SignalTargetSubscriber,
			NegotiationSeq: seq,
		})
	}
}

func (t *PCTransport) SendPLI(ssrc uint32) {
	t.mu.Lock()
	closed := t.closed
	t.mu.Unlock()
	if closed || ssrc == 0 {
		return
	}
	_ = t.pc.WriteRTCP([]rtcp.Packet{
		&rtcp.PictureLossIndication{MediaSSRC: ssrc},
	})
}

func (t *PCTransport) SendDownlinkData(payload []byte) {
	t.mu.Lock()
	dc := t.downlinkDataCh
	closed := t.closed
	t.mu.Unlock()
	if closed || dc == nil || dc.ReadyState() != webrtc.DataChannelStateOpen {
		return
	}
	_ = dc.Send(payload)
}

func (t *PCTransport) NegotiatedVideoCodecs() map[agora.VideoCodecType]webrtc.RTPCodecCapability {
	t.mu.Lock()
	defer t.mu.Unlock()
	cp := make(map[agora.VideoCodecType]webrtc.RTPCodecCapability, len(t.negotiatedCodecs))
	for k, v := range t.negotiatedCodecs {
		cp[k] = v
	}
	return cp
}

func (t *PCTransport) Close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	if t.debounceTimer != nil {
		t.debounceTimer.Stop()
	}
	t.mu.Unlock()
	_ = t.pc.Close()
}

func (t *PCTransport) flushPendingCandidatesLocked() {
	for _, c := range t.pendingCandidates {
		_ = t.pc.AddICECandidate(c)
	}
	t.pendingCandidates = t.pendingCandidates[:0]
}

func (t *PCTransport) readSenderRTCPLoop(sender *webrtc.RTPSender, _ string, onRTCP func([]rtcp.Packet)) {
	for {
		pkts, _, err := sender.ReadRTCP()
		if err != nil {
			return
		}
		if onRTCP != nil && len(pkts) > 0 {
			onRTCP(pkts)
		}
	}
}

// updateNegotiatedCodecsLocked 解析客户端 Subscriber Answer SDP，精确提取当前浏览器实际支持的视频编码集合
func (t *PCTransport) updateNegotiatedCodecsLocked(rawSDP string) {
	var parsed sdp.SessionDescription
	if err := parsed.Unmarshal([]byte(rawSDP)); err != nil {
		return
	}
	found := make(map[agora.VideoCodecType]webrtc.RTPCodecCapability)
	for _, md := range parsed.MediaDescriptions {
		if md.MediaName.Media != "video" {
			continue
		}
		for _, attr := range md.Attributes {
			if !strings.EqualFold(attr.Key, "rtpmap") {
				continue
			}
			val := strings.ToLower(attr.Value)
			switch {
			case strings.Contains(val, "h264/90000"):
				found[agora.VideoCodecH264] = webrtc.RTPCodecCapability{
					MimeType:    webrtc.MimeTypeH264,
					ClockRate:   90000,
					SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
				}
			case strings.Contains(val, "vp8/90000"):
				found[agora.VideoCodecVP8] = webrtc.RTPCodecCapability{
					MimeType:  webrtc.MimeTypeVP8,
					ClockRate: 90000,
				}
			case strings.Contains(val, "h265/90000") || strings.Contains(val, "hevc/90000"):
				found[agora.VideoCodecH265] = webrtc.RTPCodecCapability{
					MimeType:  webrtc.MimeTypeH265,
					ClockRate: 90000,
				}
			case strings.Contains(val, "av1/90000"):
				found[agora.VideoCodecAV1] = webrtc.RTPCodecCapability{
					MimeType:  webrtc.MimeTypeAV1,
					ClockRate: 90000,
				}
			}
		}
	}
	if len(found) > 0 {
		t.negotiatedCodecs = found
	}
}

func defaultSupportedVideoCodecs() map[agora.VideoCodecType]webrtc.RTPCodecCapability {
	return map[agora.VideoCodecType]webrtc.RTPCodecCapability{
		agora.VideoCodecH264: {
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
		},
		agora.VideoCodecVP8: {
			MimeType:  webrtc.MimeTypeVP8,
			ClockRate: 90000,
		},
	}
}
