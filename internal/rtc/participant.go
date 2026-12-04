package rtc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/auth"
	"github.com/kk-rtc/kk-agora-relay-go/internal/bridge"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
)

// ErrMissingRTCToken 客户端 join 请求未携带声网 rtcToken
var ErrMissingRTCToken = errors.New("missing agora rtc token")

type ParticipantState int32

const (
	StateJoining ParticipantState = iota
	StateJoined
	StateActive
	StateDisconnected
	StateClosed
)

type ParticipantParams struct {
	Claims           *auth.GatewayClaims
	RTCToken         string // 客户端 join 请求携带的声网 rtcToken（uid 由 Claims 决定，须与 Token 一致）
	AutoSubscribe    bool
	WorkerCfg        *config.WorkerConfig
	WebRTCFactory    *WebRTCFactory
	AgoraEngine      agora.EngineDriver
	KMSProvider      kms.Provider
	TranscodeLimiter *bridge.VideoTranscodeLimiter
	InitialSink      ResponseSink
	OnClosed         func(sid, channelID, uid string)
}

// Participant 代表单个接入网关的客户端实例（单聊与多聊统一模型：1 Participant ⇄ 1 TransportManager ⇄ 1 AgoraSession）
type Participant struct {
	sid       string
	channelID string
	uid       string
	claims    *auth.GatewayClaims
	cfg       *config.WorkerConfig
	kms       kms.Provider

	state      atomic.Int32
	signalPipe *SequencedDispatcher
	transports *TransportManager
	agoraSess  *agora.Session
	bridge     *bridge.MediaBridge
	subMgr     *SubscriptionManager

	iceServers []protocol.ICEServer

	mu            sync.Mutex
	pendingTracks map[string]protocol.AddTrackRequest
	graceTimer    *time.Timer
	onClosed      func(sid, channelID, uid string)
	closeOnce     sync.Once
}

func NewParticipant(ctx context.Context, p ParticipantParams) (*Participant, error) {
	sid := generateParticipantSID()
	if p.RTCToken == "" {
		return nil, ErrMissingRTCToken
	}
	creds, err := p.KMSProvider.AcquireChannelCredentials(ctx, p.Claims.ChannelID, p.Claims.UID, p.Claims.CanPublish)
	if err != nil {
		return nil, err
	}

	protoICEServers := auth.BuildTURNCredentials(
		p.WorkerCfg.TURN.URLs,
		p.WorkerCfg.TURN.SharedKey,
		p.Claims.UID,
		p.WorkerCfg.TURN.CredTTL,
	)
	pionICEServers := make([]webrtc.ICEServer, 0, len(protoICEServers))
	for _, s := range protoICEServers {
		pionICEServers = append(pionICEServers, webrtc.ICEServer{
			URLs:           s.URLs,
			Username:       s.Username,
			Credential:     s.Credential,
			CredentialType: webrtc.ICECredentialTypePassword,
		})
	}

	audioMixMode := p.WorkerCfg.Agora.AudioMixMode || p.Claims.AudioMixMode

	pt := &Participant{
		sid:           sid,
		channelID:     p.Claims.ChannelID,
		uid:           p.Claims.UID,
		claims:        p.Claims,
		cfg:           p.WorkerCfg,
		kms:           p.KMSProvider,
		signalPipe:    NewSequencedDispatcher(p.InitialSink),
		iceServers:    protoICEServers,
		pendingTracks: make(map[string]protocol.AddTrackRequest),
		onClosed:      p.OnClosed,
	}
	pt.state.Store(int32(StateJoining))

	tm, err := NewTransportManager(p.WebRTCFactory, pionICEServers, p.WorkerCfg.NegotiateDebounce, PCTransportCallbacks{
		OnICECandidate: func(target protocol.SignalTarget, candidateInit string) {
			pt.signalPipe.Send(&protocol.SignalResponse{
				Trickle: &protocol.TrickleMessage{
					Target:        target,
					CandidateInit: candidateInit,
				},
			})
		},
		OnOffer: func(offer protocol.SessionDescription) {
			pt.signalPipe.Send(&protocol.SignalResponse{Offer: &offer})
		},
		OnAnswer: func(answer protocol.SessionDescription) {
			pt.signalPipe.Send(&protocol.SignalResponse{Answer: &answer})
		},
		OnICEConnected: func(target protocol.SignalTarget) {
			if target == protocol.SignalTargetSubscriber {
				pt.state.CompareAndSwap(int32(StateJoined), int32(StateActive))
			}
		},
		OnICEFailed: func(target protocol.SignalTarget) {
			if target == protocol.SignalTargetSubscriber && pt.State() == StateActive {
				pt.transports.TriggerSubscriberICERestart()
			}
		},
		OnTrack: func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
			if !pt.claims.CanPublish {
				return
			}
			pt.bridge.AttachUplinkTrack(track)
			pt.notifyTrackPublished(track)
		},
		OnDataChannelMessage: func(data []byte) {
			if pt.claims.CanPublishData {
				_ = pt.agoraSess.SendStreamMessage(data)
			}
		},
	})
	if err != nil {
		creds.Wipe()
		return nil, err
	}
	pt.transports = tm

	agoraSess, err := agora.NewSession(p.AgoraEngine, p.Claims.ChannelID, p.Claims.UID, audioMixMode, agora.SessionCallbacks{
		OnEncryptionError: func(_ int) {
			pt.signalPipe.Send(&protocol.SignalResponse{
				Error: "agora channel encryption key mismatch",
			})
		},
		OnRemoteUserJoined: func(remoteUID string) {
			if pt.subMgr == nil {
				return
			}
			info := pt.subMgr.OnRemoteUserJoined(remoteUID)
			pt.signalPipe.Send(&protocol.SignalResponse{
				Update: &protocol.ParticipantUpdate{Participants: []protocol.ParticipantInfo{info}},
			})
		},
		OnRemoteUserLeft: func(remoteUID string, _ int) {
			if pt.subMgr == nil {
				return
			}
			info := pt.subMgr.OnRemoteUserLeft(remoteUID)
			pt.signalPipe.Send(&protocol.SignalResponse{
				Update: &protocol.ParticipantUpdate{Participants: []protocol.ParticipantInfo{info}},
			})
		},
		OnRemoteAudioStateChanged: func(remoteUID string, published, muted bool) {
			if pt.subMgr == nil || !pt.claims.CanSubscribe {
				return
			}
			info := pt.subMgr.OnRemoteAudioStateChanged(remoteUID, published, muted)
			pt.signalPipe.Send(&protocol.SignalResponse{
				Update: &protocol.ParticipantUpdate{Participants: []protocol.ParticipantInfo{info}},
			})
		},
		OnRemoteVideoStateChanged: func(remoteUID string, published, muted bool) {
			if pt.subMgr == nil || !pt.claims.CanSubscribe {
				return
			}
			info := pt.subMgr.OnRemoteVideoStateChanged(remoteUID, published, muted)
			pt.signalPipe.Send(&protocol.SignalResponse{
				Update: &protocol.ParticipantUpdate{Participants: []protocol.ParticipantInfo{info}},
			})
		},
		OnIntraRequestReceived: func() {
			if pt.bridge != nil {
				pt.bridge.RequestAllUplinkKeyframes()
			}
		},
		OnTargetBitrateChanged: func(targetBitrateBps uint32) {
			pt.signalPipe.Send(&protocol.SignalResponse{
				SubscribedQuality: &protocol.SubscribedQualityUpdate{
					TargetBitrateBps: targetBitrateBps,
				},
			})
		},
		OnAudioVolumeIndication: func(speakers []agora.SpeakerVolume) {
			list := make([]protocol.SpeakerInfo, 0, len(speakers))
			for _, sp := range speakers {
				if sp.Volume > 5 {
					list = append(list, protocol.SpeakerInfo{
						UID:    sp.UID,
						Level:  float32(sp.Volume) / 255.0,
						Active: sp.Volume > 25,
					})
				}
			}
			if len(list) > 0 {
				pt.signalPipe.Send(&protocol.SignalResponse{
					SpeakersChanged: &protocol.SpeakersChanged{Speakers: list},
				})
			}
		},
		OnStreamMessage: func(remoteUID string, data []byte) {
			envelope, err := json.Marshal(struct {
				SenderUID string `json:"senderUid"`
				Payload   []byte `json:"payload"`
			}{SenderUID: remoteUID, Payload: data})
			if err == nil {
				pt.transports.SendDownlinkData(envelope)
			}
		},
		OnEncodedVideoFrame: func(frame agora.EncodedVideoFrame) {
			if pt.bridge != nil {
				pt.bridge.HandleEncodedVideoFrame(frame)
			}
		},
		OnRawYUVVideoFrame: func(frame agora.RawYUVVideoFrame) {
			if pt.bridge != nil {
				pt.bridge.HandleRawYUVVideoFrame(frame)
			}
		},
		OnPlaybackPCM10ms: func(frame agora.PCM10msAudioFrame) {
			if pt.bridge != nil {
				pt.bridge.HandlePlaybackPCM10ms(frame)
			}
		},
	})
	if err != nil {
		creds.Wipe()
		tm.Close()
		return nil, err
	}
	pt.agoraSess = agoraSess
	agoraSess.SetIngressEstimates(agora.IngressEstimates{
		AudioBps:     int64(p.WorkerCfg.Agora.IngressEstAudioKbps) * 1000,
		VideoHighBps: int64(p.WorkerCfg.Agora.IngressEstVideoHighKbps) * 1000,
		VideoLowBps:  int64(p.WorkerCfg.Agora.IngressEstVideoLowKbps) * 1000,
	})
	pt.bridge = bridge.NewMediaBridge(pt, agoraSess, p.TranscodeLimiter, audioMixMode, p.WorkerCfg.WebRTC.MTUSize)
	pt.subMgr = NewSubscriptionManager(p.AutoSubscribe && p.Claims.CanSubscribe, agoraSess, pt.bridge)

	if err := agoraSess.Connect(p.RTCToken, creds); err != nil {
		pt.bridge.Close()
		agoraSess.Close()
		tm.Close()
		return nil, err
	}

	metrics.ActiveParticipants.Inc()
	return pt, nil
}

// Start 生成初始 Subscriber SDP Offer 并向客户端发送首包 JoinResponse
func (p *Participant) Start() error {
	subOffer, err := p.transports.CreateInitialSubscriberOffer()
	if err != nil {
		return err
	}
	p.state.Store(int32(StateJoined))
	p.signalPipe.Send(&protocol.SignalResponse{
		Join: &protocol.JoinResponse{
			ParticipantSID:    p.sid,
			ChannelID:         p.channelID,
			UID:               p.uid,
			SubscriberPrimary: true,
			ICEServers:        p.iceServers,
			SubscriberOffer:   subOffer,
			OtherParticipants: p.subMgr.SnapshotParticipants(),
			PingIntervalSec:   int(p.cfg.PingInterval.Seconds()),
			PingTimeoutSec:    int(p.cfg.PingTimeout.Seconds()),
			ServerVersion:     "kk-agora-relay-go/1.0.0",
		},
	})
	return nil
}

func (p *Participant) SID() string             { return p.sid }
func (p *Participant) ChannelID() string       { return p.channelID }
func (p *Participant) UID() string             { return p.uid }
func (p *Participant) State() ParticipantState { return ParticipantState(p.state.Load()) }
func (p *Participant) DownlinkTrackCount() int { return p.bridge.ActiveDownlinkTrackCount() }

// IngressSnapshot 返回本 Participant 的声网连接当前从 SD-RTN 拉取的订阅与码率
func (p *Participant) IngressSnapshot() agora.IngressSnapshot { return p.agoraSess.IngressSnapshot() }

// HandleSignalRequest 处理客户端上行 WebSocket 信令请求
func (p *Participant) HandleSignalRequest(ctx context.Context, req *protocol.SignalRequest) {
	if p.State() == StateClosed || req == nil {
		return
	}

	switch {
	case req.Ping != nil:
		p.signalPipe.Send(&protocol.SignalResponse{
			Pong: &protocol.PongMessage{
				LastPingTimestamp: req.Ping.Timestamp,
				Timestamp:         time.Now().UnixMilli(),
			},
		})

	case req.AddTrack != nil:
		p.mu.Lock()
		p.pendingTracks[req.AddTrack.CID] = *req.AddTrack
		p.mu.Unlock()

	case req.Offer != nil:
		if err := p.transports.HandleClientOffer(*req.Offer); err != nil {
			p.signalPipe.Send(&protocol.SignalResponse{Error: "publisher offer failed: " + err.Error()})
		}

	case req.Answer != nil:
		if err := p.transports.HandleClientAnswer(*req.Answer); err != nil {
			p.signalPipe.Send(&protocol.SignalResponse{Error: "subscriber answer failed: " + err.Error()})
		}

	case req.Trickle != nil:
		_ = p.transports.AddICECandidate(*req.Trickle)

	case req.Mute != nil:
		if req.Mute.Type == protocol.TrackTypeAudio {
			_ = p.agoraSess.MuteLocalAudio(req.Mute.Muted)
		} else if req.Mute.Type == protocol.TrackTypeVideo {
			_ = p.agoraSess.MuteLocalVideo(req.Mute.Muted)
		}
		p.signalPipe.Send(&protocol.SignalResponse{Mute: req.Mute})

	case req.Subscription != nil:
		if p.claims.CanSubscribe {
			p.subMgr.ApplyClientSubscription(*req.Subscription)
		}

	case req.TrackSetting != nil:
		if p.claims.CanSubscribe {
			p.subMgr.ApplyTrackSettings(*req.TrackSetting)
		}

	case req.SyncState != nil:
		if req.SyncState.SubscriberAnswer != nil {
			_ = p.transports.HandleClientAnswer(*req.SyncState.SubscriberAnswer)
		}
		p.signalPipe.ReplaySince(req.SyncState.LastReceivedSeq)

	case req.RefreshRTCToken != "":
		if err := p.RenewRTCToken(req.RefreshRTCToken); err != nil {
			p.signalPipe.Send(&protocol.SignalResponse{Error: "renew rtc token failed: " + err.Error()})
		}

	case req.Leave != nil:
		p.Close("client_leave")
	}
}

// RenewRTCToken 使用客户端（业务系统）重新签发的声网 rtcToken 续期当前 RtcConnection。
// 中继无法本地校验 Token 与 uid 的对应关系（不持有 App Certificate），由声网服务端拒绝 uid 不匹配的 Token。
func (p *Participant) RenewRTCToken(token string) error {
	if token == "" {
		return ErrMissingRTCToken
	}
	if p.State() == StateClosed {
		return nil
	}
	return p.agoraSess.RenewToken(token)
}

// OnSignalConnClosed 当底层 WebSocket 断开时启动 30s 闪断重连保活窗口（期间声网 RtcConnection 不断线）
func (p *Participant) OnSignalConnClosed(connID string) {
	if p.State() == StateClosed {
		return
	}
	if !p.signalPipe.DetachIfMatch(connID) {
		return
	}

	p.mu.Lock()
	if p.State() == StateClosed {
		p.mu.Unlock()
		return
	}
	prev := ParticipantState(p.state.Swap(int32(StateDisconnected)))
	if prev != StateDisconnected {
		metrics.ReconnectingParticipants.Inc()
	}
	if p.graceTimer != nil {
		p.graceTimer.Stop()
	}
	grace := p.cfg.ReconnectGracePeriod
	if grace <= 0 {
		grace = 30 * time.Second
	}
	p.graceTimer = time.AfterFunc(grace, func() {
		p.Close("reconnect_grace_timeout")
	})
	p.mu.Unlock()
}

// Resume 30s 窗口内客户端携原 sid 重连：原子替换信令 Sink 并触发 Subscriber PC ICE Restart
func (p *Participant) Resume(newSink ResponseSink) bool {
	p.mu.Lock()
	if p.State() == StateClosed {
		p.mu.Unlock()
		return false
	}
	if p.graceTimer != nil {
		p.graceTimer.Stop()
		p.graceTimer = nil
	}
	prev := ParticipantState(p.state.Swap(int32(StateActive)))
	if prev == StateDisconnected {
		metrics.ReconnectingParticipants.Dec()
	}
	p.mu.Unlock()

	p.signalPipe.SwapSink(newSink)
	p.transports.TriggerSubscriberICERestart()
	return true
}

func (p *Participant) Close(reason string) {
	p.closeOnce.Do(func() {
		prev := ParticipantState(p.state.Swap(int32(StateClosed)))
		if prev == StateDisconnected {
			metrics.ReconnectingParticipants.Dec()
		}

		p.mu.Lock()
		if p.graceTimer != nil {
			p.graceTimer.Stop()
			p.graceTimer = nil
		}
		p.mu.Unlock()

		p.signalPipe.Send(&protocol.SignalResponse{
			Leave: &protocol.LeaveMessage{
				CanReconnect: false,
				Reason:       reason,
			},
		})
		p.signalPipe.Close()
		p.bridge.Close()
		p.transports.Close()
		p.agoraSess.Close()

		metrics.ActiveParticipants.Dec()
		if p.onClosed != nil {
			p.onClosed(p.sid, p.channelID, p.uid)
		}
	})
}

// --- 实现 bridge.SubscriberHost 接口 ---

func (p *Participant) AddDownlinkTrack(track *webrtc.TrackLocalStaticRTP, onRTCP func([]rtcp.Packet)) error {
	return p.transports.AddDownlinkTrack(track, onRTCP)
}

func (p *Participant) RemoveDownlinkTrack(track *webrtc.TrackLocalStaticRTP) {
	p.transports.RemoveDownlinkTrack(track)
}

func (p *Participant) NegotiatedVideoCodecs() map[agora.VideoCodecType]webrtc.RTPCodecCapability {
	return p.transports.NegotiatedVideoCodecs()
}

func (p *Participant) SendPublisherPLI(ssrc uint32) {
	p.transports.SendPublisherPLI(ssrc)
}

func (p *Participant) NotifyStreamState(info protocol.StreamStateInfo) {
	p.signalPipe.Send(&protocol.SignalResponse{
		StreamStateUpdate: &protocol.StreamStateUpdate{
			StreamStates: []protocol.StreamStateInfo{info},
		},
	})
}

func (p *Participant) notifyTrackPublished(track *webrtc.TrackRemote) {
	tType := protocol.TrackTypeVideo
	if track.Kind() == webrtc.RTPCodecTypeAudio {
		tType = protocol.TrackTypeAudio
	}
	cid := track.ID()
	p.signalPipe.Send(&protocol.SignalResponse{
		TrackPublished: &protocol.TrackPublishedResponse{
			CID: cid,
			Track: protocol.TrackInfo{
				SID:      "UP_" + p.uid + "_" + cid,
				CID:      cid,
				Type:     tType,
				MimeType: track.Codec().MimeType,
			},
		},
	})
}

func generateParticipantSID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "PA_" + hex.EncodeToString(b[:])
}
