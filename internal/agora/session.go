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

	conn, err := engine.NewConnection(cb)
	if err != nil {
		return nil, err
	}

	s := &Session{
		channelID:    channelID,
		uid:          uid,
		audioMixMode: audioMixMode,
		conn:         conn,
	}
	s.intraThrottler = NewIntraRequestThrottler(func(remoteUID string) {
		if !s.closed.Load() {
			_ = s.conn.SendIntraRequest(remoteUID)
		}
	})
	return s, nil
}

// Connect 启用声网内置加密（立即擦除 Go 侧密钥内存）并加入频道
func (s *Session) Connect(creds *kms.ChannelCredentials) error {
	defer creds.Wipe()
	if err := s.conn.EnableEncryptionAndConnect(s.channelID, s.uid, creds, s.audioMixMode); err != nil {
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

func (s *Session) SubscribeAudio(remoteUID string) error {
	if s.closed.Load() || s.audioMixMode {
		return nil
	}
	return s.conn.SubscribeAudio(remoteUID)
}

func (s *Session) UnsubscribeAudio(remoteUID string) error {
	if s.closed.Load() || s.audioMixMode {
		return nil
	}
	return s.conn.UnsubscribeAudio(remoteUID)
}

func (s *Session) SubscribeVideo(remoteUID string, opts VideoSubOptions) error {
	if s.closed.Load() {
		return nil
	}
	return s.conn.SubscribeVideo(remoteUID, opts)
}

func (s *Session) UnsubscribeVideo(remoteUID string) error {
	if s.closed.Load() {
		return nil
	}
	s.intraThrottler.RemovePeer(remoteUID)
	return s.conn.UnsubscribeVideo(remoteUID)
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
	s.conn.DisconnectAndRelease()
	metrics.ActiveAgoraConnections.Dec()
}
