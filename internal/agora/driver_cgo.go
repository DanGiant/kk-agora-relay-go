//go:build agora_sdk

package agora

import (
	"fmt"
	"sync"
	"time"

	agoraservice "github.com/AgoraIO-Extensions/Agora-Golang-Server-SDK/v2/go_sdk/rtc"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/pool"
)

type cgoEngineDriver struct {
	initOnce sync.Once
	initErr  error
}

// NewDefaultEngine 生产环境 (-tags agora_sdk) 创建声网官方 Go SDK 全局单例驱动
func NewDefaultEngine() EngineDriver {
	return &cgoEngineDriver{}
}

func (e *cgoEngineDriver) Init(cfg config.AgoraConfig) error {
	e.initOnce.Do(func() {
		svcCfg := agoraservice.NewAgoraServiceConfig()
		svcCfg.AppId = cfg.AppID
		svcCfg.EnableVideo = true          // 避坑项：SDK 默认为 false，必须显式设为 true
		svcCfg.EnableAudioProcessor = true // 开启音频处理器
		svcCfg.EnableAudioDevice = false   // 服务端无声卡设备
		svcCfg.UseStringUid = cfg.UseStringUID
		svcCfg.AudioScenario = agoraservice.AudioScenarioDefault // 覆盖默认 AI 场景，保证全版本 Native 互通
		svcCfg.APMModel = agoraservice.ApmModeOff                // 关闭无谓的服务端 AI 降噪开销
		svcCfg.IdleMode = true                                   // 开启 2s 延迟销毁保护队列
		if cfg.LogPath != "" {
			svcCfg.LogPath = cfg.LogPath
		}
		if code := agoraservice.Initialize(svcCfg); code != 0 {
			e.initErr = fmt.Errorf("agoraservice.Initialize failed with code=%d", code)
		}
	})
	return e.initErr
}

func (e *cgoEngineDriver) Shutdown() {
	// 严格等待 2.5s 跨过 IdleMode 的 2s 异步连接回收周期后再释放全局单例
	time.Sleep(2500 * time.Millisecond)
	agoraservice.Release()
}

func (e *cgoEngineDriver) NewConnection(cb SessionCallbacks) (ConnectionDriver, error) {
	connCfg := agoraservice.RtcConnectionConfig{
		AutoSubscribeAudio: false, // 强制显式按需订阅
		AutoSubscribeVideo: false,
		ClientRole:         agoraservice.ClientRoleBroadcaster,
		ChannelProfile:     agoraservice.ChannelProfileLiveBroadcasting,
	}
	// 铁律：预分配编码音视频发送轨道（仅预创建管道，暂不向频道发流）
	pubCfg := agoraservice.NewRtcConnectionPublishConfig()
	pubCfg.IsPublishAudio = true
	pubCfg.AudioPublishType = agoraservice.AudioPublishTypeEncodedPcm
	pubCfg.IsPublishVideo = true
	pubCfg.VideoPublishType = agoraservice.VideoPublishTypeEncodedImage

	conn := agoraservice.NewRtcConnection(&connCfg, pubCfg)
	if conn == nil {
		return nil, fmt.Errorf("agoraservice.NewRtcConnection returned nil")
	}

	// 开启远端小流关键帧请求支持
	if param := conn.GetAgoraParameter(); param != nil {
		_ = param.SetParameters(`{"rtc.video.enable_minor_stream_intra_request":true}`)
	}

	d := &cgoConnectionDriver{
		conn: conn,
		cb:   cb,
	}
	d.registerObservers()
	return d, nil
}

type cgoConnectionDriver struct {
	conn         *agoraservice.RtcConnection
	cb           SessionCallbacks
	dataStreamID int
	hasDataStrm  bool
}

func (d *cgoConnectionDriver) registerObservers() {
	_ = d.conn.RegisterObserver(&agoraservice.RtcConnectionObserver{
		OnConnected: func(_ *agoraservice.RtcConnection, _ *agoraservice.RtcConnectionInfo, _ int) {
			if d.cb.OnConnected != nil {
				d.cb.OnConnected()
			}
		},
		OnDisconnected: func(_ *agoraservice.RtcConnection, _ *agoraservice.RtcConnectionInfo, reason int) {
			if d.cb.OnDisconnected != nil {
				d.cb.OnDisconnected(fmt.Sprintf("code_%d", reason))
			}
		},
		OnEncryptionError: func(_ *agoraservice.RtcConnection, errType int) {
			if d.cb.OnEncryptionError != nil {
				d.cb.OnEncryptionError(errType)
			}
		},
		OnAIQoSCapabilityMissing: func(_ *agoraservice.RtcConnection, _ int) int {
			return int(agoraservice.AudioScenarioDefault)
		},
		OnUserJoined: func(_ *agoraservice.RtcConnection, uid string) {
			if d.cb.OnRemoteUserJoined != nil {
				d.cb.OnRemoteUserJoined(uid)
			}
		},
		OnUserLeft: func(_ *agoraservice.RtcConnection, uid string, reason int) {
			if d.cb.OnRemoteUserLeft != nil {
				d.cb.OnRemoteUserLeft(uid, reason)
			}
		},
	})

	localUser := d.conn.GetLocalUser()
	_ = localUser.RegisterObserver(&agoraservice.LocalUserObserver{
		OnIntraRequestReceived: func(_ *agoraservice.LocalUser) {
			if d.cb.OnIntraRequestReceived != nil {
				d.cb.OnIntraRequestReceived()
			}
		},
		OnLocalVideoTrackStatistics: func(_ *agoraservice.LocalUser, stats *agoraservice.LocalVideoTrackStats) {
			if stats != nil && stats.TargetMediaBitrateBps > 0 && d.cb.OnTargetBitrateChanged != nil {
				d.cb.OnTargetBitrateChanged(uint32(stats.TargetMediaBitrateBps))
			}
		},
		OnUserAudioTrackStateChanged: func(_ *agoraservice.LocalUser, uid string, _ *agoraservice.RemoteAudioTrack, state int, reason int, _ int) {
			if d.cb.OnRemoteAudioStateChanged != nil {
				published := state != 0
				muted := reason == 5
				d.cb.OnRemoteAudioStateChanged(uid, published, muted)
			}
		},
		OnUserVideoTrackStateChanged: func(_ *agoraservice.LocalUser, uid string, _ *agoraservice.RemoteVideoTrack, state int, reason int, _ int) {
			if d.cb.OnRemoteVideoStateChanged != nil {
				published := state != 0
				muted := reason == 5
				d.cb.OnRemoteVideoStateChanged(uid, published, muted)
			}
		},
		OnAudioVolumeIndication: func(_ *agoraservice.LocalUser, speakers []*agoraservice.AudioVolumeInfo, _ int) {
			if d.cb.OnAudioVolumeIndication == nil || len(speakers) == 0 {
				return
			}
			out := make([]SpeakerVolume, 0, len(speakers))
			for _, sp := range speakers {
				out = append(out, SpeakerVolume{UID: sp.UserId, Volume: sp.Volume})
			}
			d.cb.OnAudioVolumeIndication(out)
		},
		OnStreamMessage: func(_ *agoraservice.LocalUser, uid string, _ int, data []byte) {
			if d.cb.OnStreamMessage == nil || len(data) == 0 {
				return
			}
			copied := make([]byte, len(data))
			copy(copied, data)
			d.cb.OnStreamMessage(uid, copied)
		},
	})

	// 1. 注册零解码视频编码帧回调（Cgo 铁律：立即使用 sync.Pool 同步深拷贝）
	_ = localUser.RegisterVideoEncodedFrameObserver(&agoraservice.VideoEncodedFrameObserver{
		OnEncodedVideoFrame: func(uid string, imageBuffer []byte, info *agoraservice.EncodedVideoFrameInfo) bool {
			if d.cb.OnEncodedVideoFrame == nil || len(imageBuffer) == 0 || info == nil {
				return true
			}
			bufCopy := pool.CopyVideoBuffer(imageBuffer)
			d.cb.OnEncodedVideoFrame(EncodedVideoFrame{
				RemoteUID:       uid,
				Data:            bufCopy,
				Codec:           fromAgoraVideoCodec(info.CodecType),
				IsKeyFrame:      info.FrameType == agoraservice.VideoFrameKeyFrame,
				Width:           info.Width,
				Height:          info.Height,
				FramesPerSecond: info.FramesPerSecond,
				StreamType:      fromAgoraStreamType(info.StreamType),
				CaptureTimeMs:   info.CaptureTimeMs,
			})
			return true
		},
	})

	// 2. 注册按需解码 YUV420 回调（仅针对个别 H.265 异构不兼容远端开启 EncodedFrameOnly=false 时才会触发）
	_ = localUser.RegisterVideoFrameObserver(&agoraservice.VideoFrameObserver{
		OnFrame: func(_ string, userId string, frame *agoraservice.VideoFrame) bool {
			if d.cb.OnRawYUVVideoFrame == nil || frame == nil || frame.Width <= 0 || frame.Height <= 0 {
				return true
			}
			ySize := int(frame.YStride) * int(frame.Height)
			uSize := int(frame.UStride) * (int(frame.Height) / 2)
			vSize := int(frame.VStride) * (int(frame.Height) / 2)
			if len(frame.YBuffer) < ySize || len(frame.UBuffer) < uSize || len(frame.VBuffer) < vSize {
				return true
			}
			buf := pool.GetVideoBuffer(ySize + uSize + vSize)
			buf = append(buf, frame.YBuffer[:ySize]...)
			buf = append(buf, frame.UBuffer[:uSize]...)
			buf = append(buf, frame.VBuffer[:vSize]...)
			d.cb.OnRawYUVVideoFrame(RawYUVVideoFrame{
				RemoteUID:     userId,
				Data:          buf,
				Width:         int(frame.Width),
				Height:        int(frame.Height),
				YStride:       int(frame.YStride),
				UStride:       int(frame.UStride),
				VStride:       int(frame.VStride),
				CaptureTimeMs: frame.RenderTimeMs,
			})
			return true
		},
	})
}

func (d *cgoConnectionDriver) EnableEncryptionAndConnect(channelID, uid string, creds *kms.ChannelCredentials, audioMixMode bool) error {
	if creds != nil && creds.EncryptionMode != kms.EncryptionNone && len(creds.EncryptionKey) > 0 {
		encCfg := &agoraservice.EncryptionConfig{
			EncryptionMode:              toAgoraEncryptionMode(creds.EncryptionMode),
			EncryptionKey:               string(creds.EncryptionKey),
			EncryptionKdfSalt:           creds.EncryptionKdfSalt,
			DatastreamEncryptionEnabled: true,
		}
		if code := d.conn.EnableEncryption(1, encCfg); code != 0 {
			return fmt.Errorf("conn.EnableEncryption failed with code=%d", code)
		}
	}

	localUser := d.conn.GetLocalUser()
	if audioMixMode {
		_ = localUser.SetPlaybackAudioFrameParameters(1, 48000, agoraservice.RawAudioFrameOpModeReadOnly, 480)
	} else {
		_ = localUser.SetPlaybackAudioFrameBeforeMixingParameters(1, 48000)
	}
	_ = localUser.SetAudioVolumeIndicationParameters(300, 3, true)

	_ = d.conn.RegisterAudioFrameObserver(&agoraservice.AudioFrameObserver{
		OnPlaybackAudioFrameBeforeMixing: func(_ *agoraservice.LocalUser, _ string, uid string, frame *agoraservice.AudioFrame) bool {
			if audioMixMode || d.cb.OnPlaybackPCM10ms == nil || frame == nil || len(frame.Buffer) == 0 {
				return true
			}
			pcmCopy := pool.CopyPCM10ms(frame.Buffer)
			d.cb.OnPlaybackPCM10ms(PCM10msAudioFrame{
				RemoteUID:  uid,
				Data:       pcmCopy,
				SampleRate: frame.SamplesPerSec,
				Channels:   frame.Channels,
				Samples:    frame.SamplesPerChannel,
			})
			return true
		},
		OnPlaybackAudioFrame: func(_ *agoraservice.LocalUser, _ string, frame *agoraservice.AudioFrame) bool {
			if !audioMixMode || d.cb.OnPlaybackPCM10ms == nil || frame == nil || len(frame.Buffer) == 0 {
				return true
			}
			pcmCopy := pool.CopyPCM10ms(frame.Buffer)
			d.cb.OnPlaybackPCM10ms(PCM10msAudioFrame{
				RemoteUID:  "",
				Data:       pcmCopy,
				SampleRate: frame.SamplesPerSec,
				Channels:   frame.Channels,
				Samples:    frame.SamplesPerChannel,
			})
			return true
		},
	}, 0, nil)

	token := ""
	if creds != nil {
		token = creds.RTCToken
	}
	if code := d.conn.Connect(token, channelID, uid); code != 0 {
		return fmt.Errorf("conn.Connect failed with code=%d", code)
	}
	if streamID, code := d.conn.CreateDataStream(false, false); code == 0 {
		d.dataStreamID = streamID
		d.hasDataStrm = true
	}
	return nil
}

func (d *cgoConnectionDriver) RenewToken(token string) error {
	if code := d.conn.RenewToken(token); code != 0 {
		return fmt.Errorf("RenewToken code=%d", code)
	}
	return nil
}

func (d *cgoConnectionDriver) SetPublishAudio(enabled bool) error {
	if enabled {
		if code := d.conn.PublishAudio(); code != 0 {
			return fmt.Errorf("PublishAudio code=%d", code)
		}
		return nil
	}
	_ = d.conn.UnpublishAudio()
	return nil
}

func (d *cgoConnectionDriver) SetPublishVideo(enabled bool) error {
	if enabled {
		if code := d.conn.PublishVideo(); code != 0 {
			return fmt.Errorf("PublishVideo code=%d", code)
		}
		return nil
	}
	_ = d.conn.UnpublishVideo()
	return nil
}

func (d *cgoConnectionDriver) MuteLocalAudio(muted bool) error {
	return d.SetPublishAudio(!muted)
}

func (d *cgoConnectionDriver) MuteLocalVideo(muted bool) error {
	return d.SetPublishVideo(!muted)
}

func (d *cgoConnectionDriver) PushEncodedAudio(payload []byte, sampleRate, samplesPerChannel, channels int) error {
	code := d.conn.PushAudioEncodedData(payload, &agoraservice.EncodedAudioFrameInfo{
		Codec:             agoraservice.AudioCodecOpus,
		SampleRateHz:      sampleRate,
		SamplesPerChannel: samplesPerChannel,
		NumberOfChannels:  channels,
	})
	if code != 0 {
		return fmt.Errorf("PushAudioEncodedData code=%d", code)
	}
	return nil
}

func (d *cgoConnectionDriver) PushPCM10msAudio(pcm []byte, sampleRate, samplesPerChannel, channels int) error {
	code := d.conn.PushAudioPcmData(pcm, sampleRate, channels, samplesPerChannel)
	if code != 0 {
		return fmt.Errorf("PushAudioPcmData code=%d", code)
	}
	return nil
}

func (d *cgoConnectionDriver) PushEncodedVideo(data []byte, codec VideoCodecType, isKeyFrame bool, width, height, fps int, streamType VideoStreamType) error {
	frameType := agoraservice.VideoFrameDeltaFrame
	if isKeyFrame {
		frameType = agoraservice.VideoFrameKeyFrame
	}
	sType := agoraservice.VideoStreamHigh
	if streamType == VideoStreamLow {
		sType = agoraservice.VideoStreamLow
	}
	code := d.conn.PushVideoEncodedData(data, &agoraservice.EncodedVideoFrameInfo{
		CodecType:       toAgoraVideoCodec(codec),
		Width:           width,
		Height:          height,
		FramesPerSecond: fps,
		FrameType:       frameType,
		StreamType:      sType,
	})
	if code != 0 {
		return fmt.Errorf("PushVideoEncodedData code=%d", code)
	}
	return nil
}

func (d *cgoConnectionDriver) SubscribeAudio(remoteUID string) error {
	if code := d.conn.GetLocalUser().SubscribeAudio(remoteUID); code != 0 {
		return fmt.Errorf("SubscribeAudio code=%d", code)
	}
	return nil
}

func (d *cgoConnectionDriver) UnsubscribeAudio(remoteUID string) error {
	_ = d.conn.GetLocalUser().UnsubscribeAudio(remoteUID)
	return nil
}

func (d *cgoConnectionDriver) SubscribeVideo(remoteUID string, opts VideoSubOptions) error {
	sType := agoraservice.VideoStreamHigh
	if opts.StreamType == VideoStreamLow {
		sType = agoraservice.VideoStreamLow
	}
	code := d.conn.GetLocalUser().SubscribeVideo(remoteUID, &agoraservice.VideoSubscriptionOptions{
		StreamType:       sType,
		EncodedFrameOnly: opts.EncodedFrameOnly,
	})
	if code != 0 {
		return fmt.Errorf("SubscribeVideo code=%d", code)
	}
	return nil
}

func (d *cgoConnectionDriver) UnsubscribeVideo(remoteUID string) error {
	_ = d.conn.GetLocalUser().UnsubscribeVideo(remoteUID)
	return nil
}

func (d *cgoConnectionDriver) SendIntraRequest(remoteUID string) error {
	if code := d.conn.SendIntraRequest(remoteUID); code != 0 {
		return fmt.Errorf("SendIntraRequest code=%d", code)
	}
	return nil
}

func (d *cgoConnectionDriver) SendStreamMessage(data []byte) error {
	if !d.hasDataStrm {
		return nil
	}
	if code := d.conn.SendStreamMessage(d.dataStreamID, data); code != 0 {
		return fmt.Errorf("SendStreamMessage code=%d", code)
	}
	return nil
}

func (d *cgoConnectionDriver) DisconnectAndRelease() {
	_ = d.conn.Disconnect()
	d.conn.Release()
}

func toAgoraEncryptionMode(m kms.EncryptionMode) agoraservice.EncryptionMode {
	switch m {
	case kms.EncryptionAES128GCM2:
		return agoraservice.EncryptionModeAes128Gcm2
	case kms.EncryptionSM4128ECB:
		return agoraservice.EncryptionModeSm4128Ecb
	default:
		return agoraservice.EncryptionModeAes256Gcm2
	}
}

func toAgoraVideoCodec(c VideoCodecType) agoraservice.VideoCodecType {
	switch c {
	case VideoCodecVP8:
		return agoraservice.VideoCodecVp8
	case VideoCodecH265:
		return agoraservice.VideoCodecH265
	case VideoCodecAV1:
		return agoraservice.VideoCodecAv1
	default:
		return agoraservice.VideoCodecH264
	}
}

func fromAgoraVideoCodec(c agoraservice.VideoCodecType) VideoCodecType {
	switch c {
	case agoraservice.VideoCodecVp8:
		return VideoCodecVP8
	case agoraservice.VideoCodecH264:
		return VideoCodecH264
	case agoraservice.VideoCodecH265:
		return VideoCodecH265
	case agoraservice.VideoCodecAv1:
		return VideoCodecAV1
	default:
		return VideoCodecUnknown
	}
}

func fromAgoraStreamType(s agoraservice.VideoStreamType) VideoStreamType {
	if s == agoraservice.VideoStreamLow {
		return VideoStreamLow
	}
	return VideoStreamHigh
}
