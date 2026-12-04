package agora

import (
	"sync"
	"sync/atomic"

	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
)

// Session 严格与单个客户端 Participant 1:1 绑定的声网频道会话封装
type Session struct {
	channelID      string
	uid            string
	audioMixMode   bool
	conn           ConnectionDriver
	intraThrottler *IntraRequestThrottler
	ingress        *IngressMeter

	pubMu          sync.Mutex
	audioPublished bool
	videoPublished bool

	closed atomic.Bool
}

func NewSession(engine EngineDriver, channelID, uid string, audioMixMode bool, cb SessionCallbacks) (*Session, error) {
	rawOnEncErr := cb.OnEncryptionError
	cb.OnEncryptionError = func(errCode int) {
		if errCode != 0 {
			metrics.AgoraEncryptionErrorsTotal.Inc()
		}
		if rawOnEncErr != nil {
			rawOnEncErr(errCode)
		}
	}

	meter := NewIngressMeter(DefaultIngressEstimates())
	if rawOnVideo := cb.OnEncodedVideoFrame; rawOnVideo != nil {
		cb.OnEncodedVideoFrame = func(frame EncodedVideoFrame) {
			// 先计量再转交：下游可能立即归还 frame.Data 缓冲
			meter.RecordVideoBytes(frame.RemoteUID, len(frame.Data))
			rawOnVideo(frame)
		}
	}

	conn, err := engine.NewConnection(cb)
	if err != nil {
		return nil, err
	}

	s := &Session{
		channelID:    channelID,
		uid:          uid,
		audioMixMode: audioMixMode,
		conn:         conn,
		ingress:      meter,
	}
	s.intraThrottler = NewIntraRequestThrottler(func(remoteUID string) {
		if !s.closed.Load() {
			_ = s.conn.SendIntraRequest(remoteUID)
		}
	})
	return s, nil
}

// Connect 使用客户端传入的声网 rtcToken 加入频道，并启用声网内置加密（立即擦除 Go 侧密钥内存）
func (s *Session) Connect(rtcToken string, creds *kms.ChannelCredentials) error {
	defer creds.Wipe()
	if err := s.conn.EnableEncryptionAndConnect(rtcToken, s.channelID, s.uid, creds, s.audioMixMode); err != nil {
		return err
	}
	metrics.ActiveAgoraConnections.Inc()
	return nil
}

func (s *Session) RenewToken(newToken string) error {
	if s.closed.Load() {
		return nil
	}
	return s.conn.RenewToken(newToken)
}

func (s *Session) EnsureAudioPublished() error {
	s.pubMu.Lock()
	defer s.pubMu.Unlock()
	if s.audioPublished {
		return nil
	}
	if err := s.conn.SetPublishAudio(true); err != nil {
		return err
	}
	s.audioPublished = true
	return nil
}

func (s *Session) EnsureVideoPublished() error {
	s.pubMu.Lock()
	defer s.pubMu.Unlock()
	if s.videoPublished {
		return nil
	}
	if err := s.conn.SetPublishVideo(true); err != nil {
		return err
	}
	s.videoPublished = true
	return nil
}

func (s *Session) MuteLocalAudio(muted bool) error {
	return s.conn.MuteLocalAudio(muted)
}

func (s *Session) MuteLocalVideo(muted bool) error {
	return s.conn.MuteLocalVideo(muted)
}

func (s *Session) PushEncodedOpus(payload []byte, sampleRate, samplesPerChannel, channels int) error {
	if s.closed.Load() {
		return nil
	}
	_ = s.EnsureAudioPublished()
	return s.conn.PushEncodedAudio(payload, sampleRate, samplesPerChannel, channels)
}

func (s *Session) PushPCM10ms(pcm []byte, sampleRate, samplesPerChannel, channels int) error {
	if s.closed.Load() {
		return nil
	}
	_ = s.EnsureAudioPublished()
	return s.conn.PushPCM10msAudio(pcm, sampleRate, samplesPerChannel, channels)
}

func (s *Session) PushEncodedVideo(data []byte, codec VideoCodecType, isKeyFrame bool, width, height, fps int, streamType VideoStreamType) error {
	if s.closed.Load() {
		return nil
	}
	_ = s.EnsureVideoPublished()
	return s.conn.PushEncodedVideo(data, codec, isKeyFrame, width, height, fps, streamType)
}

// SubscribeAudio 订阅远端音频。
// 注意：混音模式（audioMixMode）只改变“下行给 H5 的轨道形态”（SDK 侧混成单路 PCM），
// 并不改变声网侧的订阅关系——AutoSubscribeAudio 恒为 false，不显式订阅就不会有任何音频进入混音。
func (s *Session) SubscribeAudio(remoteUID string) error {
	if s.closed.Load() {
		return nil
	}
	if err := s.conn.SubscribeAudio(remoteUID); err != nil {
		return err
	}
	s.ingress.SetAudio(remoteUID, true)
	return nil
}

func (s *Session) UnsubscribeAudio(remoteUID string) error {
	if s.closed.Load() {
		return nil
	}
	s.ingress.SetAudio(remoteUID, false)
	return s.conn.UnsubscribeAudio(remoteUID)
}

func (s *Session) SubscribeVideo(remoteUID string, opts VideoSubOptions) error {
	if s.closed.Load() {
		return nil
	}
	if err := s.conn.SubscribeVideo(remoteUID, opts); err != nil {
		return err
	}
	s.ingress.SetVideo(remoteUID, opts)
	return nil
}

func (s *Session) UnsubscribeVideo(remoteUID string) error {
	if s.closed.Load() {
		return nil
	}
	s.intraThrottler.RemovePeer(remoteUID)
	s.ingress.RemoveVideo(remoteUID)
	return s.conn.UnsubscribeVideo(remoteUID)
}

// SetIngressEstimates 设置无法实测时使用的名义入口码率
func (s *Session) SetIngressEstimates(est IngressEstimates) {
	s.ingress.SetEstimates(est)
}

// IngressSnapshot 返回本 Session 当前从 SD-RTN 拉取的订阅与码率快照
func (s *Session) IngressSnapshot() IngressSnapshot {
	return s.ingress.Snapshot()
}

// RequestRemoteKeyframe 经 1s 尾部补发节流器请求远端声网客户端重发关键帧
func (s *Session) RequestRemoteKeyframe(remoteUID string) {
	if s.closed.Load() {
		return
	}
	s.intraThrottler.Request(remoteUID)
}

func (s *Session) SendStreamMessage(data []byte) error {
	if s.closed.Load() {
		return nil
	}
	return s.conn.SendStreamMessage(data)
}

func (s *Session) Close() {
	if !s.closed.CompareAndSwap(false, true) {
		return
	}
	s.intraThrottler.Close()
	s.ingress.Reset()
	s.conn.DisconnectAndRelease()
	metrics.ActiveAgoraConnections.Dec()
}
