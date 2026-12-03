package rtc

import (
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
)

// TransportManager 借鉴 livekit-server pkg/rtc/transportmanager.go：
// 同时管理 Subscriber PC (服务端发起 Offer) 与 Publisher PC (客户端发起 Offer)，从架构上根除 SDP Glare。
type TransportManager struct {
	subscriber *PCTransport
	publisher  *PCTransport
}

func NewTransportManager(
	factory *WebRTCFactory,
	iceServers []webrtc.ICEServer,
	debounce time.Duration,
	cb PCTransportCallbacks,
) (*TransportManager, error) {
	sub, err := NewPCTransport(factory, protocol.SignalTargetSubscriber, iceServers, debounce, cb)
	if err != nil {
		return nil, err
	}
	pub, err := NewPCTransport(factory, protocol.SignalTargetPublisher, iceServers, debounce, cb)
	if err != nil {
		sub.Close()
		return nil, err
	}
	return &TransportManager{
		subscriber: sub,
		publisher:  pub,
	}, nil
}

func (m *TransportManager) CreateInitialSubscriberOffer() (*protocol.SessionDescription, error) {
	return m.subscriber.CreateInitialSubscriberOffer()
}

func (m *TransportManager) HandleClientOffer(offer protocol.SessionDescription) error {
	return m.publisher.HandleRemoteOffer(offer)
}

func (m *TransportManager) HandleClientAnswer(answer protocol.SessionDescription) error {
	return m.subscriber.HandleRemoteAnswer(answer)
}

func (m *TransportManager) AddICECandidate(trickle protocol.TrickleMessage) error {
	if trickle.Target == protocol.SignalTargetPublisher {
		return m.publisher.AddICECandidate(trickle.CandidateInit)
	}
	return m.subscriber.AddICECandidate(trickle.CandidateInit)
}

func (m *TransportManager) AddDownlinkTrack(track *webrtc.TrackLocalStaticRTP, onRTCP func([]rtcp.Packet)) error {
	return m.subscriber.AddOrReuseTrack(track, onRTCP)
}

func (m *TransportManager) RemoveDownlinkTrack(track *webrtc.TrackLocalStaticRTP) {
	m.subscriber.RemoveAndRecycleTrack(track)
}

func (m *TransportManager) NegotiatedVideoCodecs() map[agora.VideoCodecType]webrtc.RTPCodecCapability {
	return m.subscriber.NegotiatedVideoCodecs()
}

func (m *TransportManager) SendPublisherPLI(ssrc uint32) {
	m.publisher.SendPLI(ssrc)
}

func (m *TransportManager) SendDownlinkData(data []byte) {
	m.subscriber.SendDownlinkData(data)
}

func (m *TransportManager) TriggerSubscriberICERestart() {
	m.subscriber.TriggerNegotiate(true)
}

func (m *TransportManager) Close() {
	m.publisher.Close()
	m.subscriber.Close()
}
