//go:build !agora_sdk

package agora

import (
	"sync"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/pool"
)

// simulatedEngine 模拟声网云端 SD-RTN 频道网络（默认纯 Go 构建，无需安装 C++ 动态库即可在本地联调与跑单测）
// 注意：该驱动依然严格遵循 1 Participant = 1 ConnectionDriver 架构，仅在模拟的 SD-RTN 云端层按 channelID 转发。
type simulatedEngine struct {
	mu       sync.RWMutex
	channels map[string]map[string]*simulatedConn
}

func NewDefaultEngine() EngineDriver {
	return &simulatedEngine{
		channels: make(map[string]map[string]*simulatedConn),
	}
}

func (e *simulatedEngine) Init(_ config.AgoraConfig) error { return nil }
func (e *simulatedEngine) Shutdown()                       {}

func (e *simulatedEngine) NewConnection(cb SessionCallbacks) (ConnectionDriver, error) {
	return &simulatedConn{
		engine:    e,
		cb:        cb,
		audioSubs: make(map[string]bool),
		videoSubs: make(map[string]VideoSubOptions),
	}, nil
}

type simulatedConn struct {
	engine       *simulatedEngine
	cb           SessionCallbacks
	channelID    string
	uid          string
	audioMixMode bool
	encKeyHash   string

	mu           sync.RWMutex
	connected    bool
	audioPub     bool
	videoPub     bool
	audioMuted   bool
	videoMuted   bool
	audioSubs    map[string]bool
	videoSubs    map[string]VideoSubOptions
}

func (c *simulatedConn) EnableEncryptionAndConnect(channelID, uid string, creds *kms.ChannelCredentials, audioMixMode bool) error {
	c.mu.Lock()
	c.channelID = channelID
	c.uid = uid
	c.audioMixMode = audioMixMode
	if creds != nil && len(creds.EncryptionKey) > 0 {
		c.encKeyHash = string(creds.EncryptionMode) + ":" + string(creds.EncryptionKey)
	}
	c.connected = true
	c.mu.Unlock()

	var existingPeers []*simulatedConn
	c.engine.mu.Lock()
	chMap, ok := c.engine.channels[channelID]
	if !ok {
		chMap = make(map[string]*simulatedConn)
		c.engine.channels[channelID] = chMap
	}
	for _, peer := range chMap {
		existingPeers = append(existingPeers, peer)
	}
	chMap[uid] = c
	c.engine.mu.Unlock()

	if c.cb.OnConnected != nil {
		go c.cb.OnConnected()
	}

	// 双向通知已在房间的其他独立 RtcConnection（精确模拟声网云端 SD-RTN 事件）
	go func() {
		for _, p := range existingPeers {
			if p.uid == uid {
				continue
			}
			if c.cb.OnRemoteUserJoined != nil {
				c.cb.OnRemoteUserJoined(p.uid)
			}
			p.mu.RLock()
			aPub, aMute, vPub, vMute := p.audioPub, p.audioMuted, p.videoPub, p.videoMuted
			p.mu.RUnlock()
			if aPub && c.cb.OnRemoteAudioStateChanged != nil {
				c.cb.OnRemoteAudioStateChanged(p.uid, true, aMute)
			}
			if vPub && c.cb.OnRemoteVideoStateChanged != nil {
				c.cb.OnRemoteVideoStateChanged(p.uid, true, vMute)
			}
			if p.cb.OnRemoteUserJoined != nil {
				p.cb.OnRemoteUserJoined(uid)
			}
		}
	}()
	return nil
}

func (c *simulatedConn) RenewToken(_ string) error { return nil }

func (c *simulatedConn) SetPublishAudio(enabled bool) error {
	c.mu.Lock()
	c.audioPub = enabled
	muted := c.audioMuted
	c.mu.Unlock()
	c.broadcastAudioState(enabled, muted)
	return nil
}

func (c *simulatedConn) SetPublishVideo(enabled bool) error {
	c.mu.Lock()
	c.videoPub = enabled
	muted := c.videoMuted
	c.mu.Unlock()
	c.broadcastVideoState(enabled, muted)
	return nil
}

func (c *simulatedConn) MuteLocalAudio(muted bool) error {
	c.mu.Lock()
	c.audioMuted = muted
	pub := c.audioPub
	c.mu.Unlock()
	c.broadcastAudioState(pub, muted)
	return nil
}

func (c *simulatedConn) MuteLocalVideo(muted bool) error {
	c.mu.Lock()
	c.videoMuted = muted
	pub := c.videoPub
	c.mu.Unlock()
	c.broadcastVideoState(pub, muted)
	return nil
}

func (c *simulatedConn) PushEncodedAudio(_ []byte, sampleRate, _, channels int) error {
	// 模拟声网服务端对端解码出 10ms 48kHz 单声道静音/活动 PCM 帧投递给订阅方
	peers := c.peers()
	for _, p := range peers {
		if !p.canRecvFrom(c) || !p.isAudioSubscribed(c.uid) {
			continue
		}
		if p.cb.OnPlaybackPCM10ms != nil {
			pcm := pool.CopyPCM10ms(make([]byte, 960))
			remoteUID := c.uid
			if p.audioMixMode {
				remoteUID = ""
			}
			p.cb.OnPlaybackPCM10ms(PCM10msAudioFrame{
				RemoteUID:  remoteUID,
				Data:       pcm,
				SampleRate: sampleRate,
				Channels:   channels,
				Samples:    480,
			})
		}
	}
	return nil
}

func (c *simulatedConn) PushPCM10msAudio(pcm []byte, sampleRate, samples, channels int) error {
	peers := c.peers()
	for _, p := range peers {
		if !p.canRecvFrom(c) || !p.isAudioSubscribed(c.uid) {
			continue
		}
		if p.cb.OnPlaybackPCM10ms != nil {
			remoteUID := c.uid
			if p.audioMixMode {
				remoteUID = ""
			}
			p.cb.OnPlaybackPCM10ms(PCM10msAudioFrame{
				RemoteUID:  remoteUID,
				Data:       pool.CopyPCM10ms(pcm),
				SampleRate: sampleRate,
				Channels:   channels,
				Samples:    samples,
			})
		}
	}
	return nil
}

func (c *simulatedConn) PushEncodedVideo(data []byte, codec VideoCodecType, isKeyFrame bool, width, height, fps int, streamType VideoStreamType) error {
	nowMs := time.Now().UnixMilli()
	peers := c.peers()
	for _, p := range peers {
		if !p.canRecvFrom(c) {
			continue
		}
		subOpt, ok := p.videoSubOption(c.uid)
		if !ok {
			continue
		}
		if subOpt.EncodedFrameOnly {
			if p.cb.OnEncodedVideoFrame != nil {
				p.cb.OnEncodedVideoFrame(EncodedVideoFrame{
					RemoteUID:       c.uid,
					Data:            pool.CopyVideoBuffer(data),
					Codec:           codec,
					IsKeyFrame:      isKeyFrame,
					Width:           width,
					Height:          height,
					FramesPerSecond: fps,
					StreamType:      streamType,
					CaptureTimeMs:   nowMs,
				})
			}
		} else if p.cb.OnRawYUVVideoFrame != nil {
			w, h := width, height
			if w <= 0 || h <= 0 {
				w, h = 640, 360
			}
			yuvSize := w * h * 3 / 2
			yuv := pool.GetVideoBuffer(yuvSize)
			yuv = yuv[:yuvSize]
			p.cb.OnRawYUVVideoFrame(RawYUVVideoFrame{
				RemoteUID:     c.uid,
				Data:          yuv,
				Width:         w,
				Height:        h,
				YStride:       w,
				UStride:       w / 2,
				VStride:       w / 2,
				CaptureTimeMs: nowMs,
			})
		}
	}
	return nil
}

func (c *simulatedConn) SubscribeAudio(remoteUID string) error {
	c.mu.Lock()
	c.audioSubs[remoteUID] = true
	c.mu.Unlock()
	return nil
}

func (c *simulatedConn) UnsubscribeAudio(remoteUID string) error {
	c.mu.Lock()
	delete(c.audioSubs, remoteUID)
	c.mu.Unlock()
	return nil
}

func (c *simulatedConn) SubscribeVideo(remoteUID string, opts VideoSubOptions) error {
	c.mu.Lock()
	c.videoSubs[remoteUID] = opts
	c.mu.Unlock()
	return nil
}

func (c *simulatedConn) UnsubscribeVideo(remoteUID string) error {
	c.mu.Lock()
	delete(c.videoSubs, remoteUID)
	c.mu.Unlock()
	return nil
}

func (c *simulatedConn) SendIntraRequest(remoteUID string) error {
	for _, p := range c.peers() {
		if p.uid == remoteUID && p.cb.OnIntraRequestReceived != nil {
			go p.cb.OnIntraRequestReceived()
		}
	}
	return nil
}

func (c *simulatedConn) SendStreamMessage(data []byte) error {
	for _, p := range c.peers() {
		if !p.canRecvFrom(c) {
			continue
		}
		if p.cb.OnStreamMessage != nil {
			cp := make([]byte, len(data))
			copy(cp, data)
			go p.cb.OnStreamMessage(c.uid, cp)
		}
	}
	return nil
}

func (c *simulatedConn) DisconnectAndRelease() {
	c.mu.Lock()
	if !c.connected {
		c.mu.Unlock()
		return
	}
	c.connected = false
	chID, uid := c.channelID, c.uid
	c.mu.Unlock()

	var notifyPeers []*simulatedConn
	c.engine.mu.Lock()
	if chMap, ok := c.engine.channels[chID]; ok {
		delete(chMap, uid)
		for _, p := range chMap {
			notifyPeers = append(notifyPeers, p)
		}
		if len(chMap) == 0 {
			delete(c.engine.channels, chID)
		}
	}
	c.engine.mu.Unlock()

	for _, p := range notifyPeers {
		if p.cb.OnRemoteUserLeft != nil {
			go p.cb.OnRemoteUserLeft(uid, 0)
		}
	}
}

func (c *simulatedConn) canRecvFrom(sender *simulatedConn) bool {
	if c.uid == sender.uid {
		return false // 声网云端天然隔离自身发流，无自环回声
	}
	if c.encKeyHash != sender.encKeyHash {
		if c.cb.OnEncryptionError != nil {
			c.cb.OnEncryptionError(1)
		}
		return false
	}
	return true
}

func (c *simulatedConn) isAudioSubscribed(remoteUID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.audioMixMode {
		return true
	}
	return c.audioSubs[remoteUID]
}

func (c *simulatedConn) videoSubOption(remoteUID string) (VideoSubOptions, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	opt, ok := c.videoSubs[remoteUID]
	return opt, ok
}

func (c *simulatedConn) peers() []*simulatedConn {
	c.engine.mu.RLock()
	defer c.engine.mu.RUnlock()
	chMap := c.engine.channels[c.channelID]
	out := make([]*simulatedConn, 0, len(chMap))
	for _, p := range chMap {
		if p.uid != c.uid {
			out = append(out, p)
		}
	}
	return out
}

func (c *simulatedConn) broadcastAudioState(published, muted bool) {
	for _, p := range c.peers() {
		if p.cb.OnRemoteAudioStateChanged != nil {
			go p.cb.OnRemoteAudioStateChanged(c.uid, published, muted)
		}
	}
}

func (c *simulatedConn) broadcastVideoState(published, muted bool) {
	for _, p := range c.peers() {
		if p.cb.OnRemoteVideoStateChanged != nil {
			go p.cb.OnRemoteVideoStateChanged(c.uid, published, muted)
		}
	}
}
