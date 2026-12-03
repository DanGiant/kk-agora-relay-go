package agora

import (
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
)

type VideoCodecType uint8

const (
	VideoCodecUnknown VideoCodecType = iota
	VideoCodecVP8
	VideoCodecH264
	VideoCodecH265
	VideoCodecAV1
)

func (c VideoCodecType) String() string {
	switch c {
	case VideoCodecVP8:
		return "VP8"
	case VideoCodecH264:
		return "H264"
	case VideoCodecH265:
		return "H265"
	case VideoCodecAV1:
		return "AV1"
	default:
		return "UNKNOWN"
	}
}

type AudioCodecType uint8

const (
	AudioCodecOpus AudioCodecType = iota + 1
	AudioCodecPCM
)

type VideoStreamType uint8

const (
	VideoStreamHigh VideoStreamType = iota
	VideoStreamLow
)

// EncodedVideoFrame Cgo 回调深拷贝后的已编码视频帧（内存由 pkg/pool 托管）
type EncodedVideoFrame struct {
	RemoteUID       string
	Data            []byte
	Codec           VideoCodecType
	IsKeyFrame      bool
	Width           int
	Height          int
	FramesPerSecond int
	StreamType      VideoStreamType
	CaptureTimeMs   int64
}

// RawYUVVideoFrame 异构编码（如 H.265 -> 旧版浏览器）按需切换 EncodedFrameOnly=false 后深拷贝的 I420 帧
type RawYUVVideoFrame struct {
	RemoteUID     string
	Data          []byte // 连续紧凑排列的 I420 [Y | U | V] 平面数据，由 pkg/pool 托管
	Width         int
	Height        int
	YStride       int
	UStride       int
	VStride       int
	CaptureTimeMs int64
}

// PCM10msAudioFrame Cgo 回调深拷贝后的 10ms 48kHz 单声道 int16 PCM 帧（由 pkg/pool 托管）
type PCM10msAudioFrame struct {
	RemoteUID  string // 混音单轨模式下为空字符串 ""
	Data       []byte // 480 samples * 2 bytes = 960 bytes
	SampleRate int
	Channels   int
	Samples    int
}

type SpeakerVolume struct {
	UID    string
	Volume int // 0 ~ 255
}

// SessionCallbacks 声网通道异步事件与媒体帧回调集合（调用方保证非阻塞）
type SessionCallbacks struct {
	OnConnected                func()
	OnDisconnected             func(reason string)
	OnEncryptionError          func(errCode int)
	OnRemoteUserJoined         func(remoteUID string)
	OnRemoteUserLeft           func(remoteUID string, reason int)
	OnRemoteAudioStateChanged  func(remoteUID string, published bool, muted bool)
	OnRemoteVideoStateChanged  func(remoteUID string, published bool, muted bool)
	OnIntraRequestReceived     func()
	OnTargetBitrateChanged     func(targetBitrateBps uint32)
	OnAudioVolumeIndication    func(speakers []SpeakerVolume)
	OnStreamMessage            func(remoteUID string, data []byte)
	OnEncodedVideoFrame        func(frame EncodedVideoFrame)
	OnRawYUVVideoFrame         func(frame RawYUVVideoFrame)
	OnPlaybackPCM10ms          func(frame PCM10msAudioFrame)
}

type VideoSubOptions struct {
	StreamType       VideoStreamType
	EncodedFrameOnly bool
}

// ConnectionDriver 底层单条声网 RtcConnection 驱动接口（生产 Cgo 与本地内存总线统一实现）
type ConnectionDriver interface {
	EnableEncryptionAndConnect(channelID, uid string, creds *kms.ChannelCredentials, audioMixMode bool) error
	RenewToken(token string) error
	SetPublishAudio(enabled bool) error
	SetPublishVideo(enabled bool) error
	MuteLocalAudio(muted bool) error
	MuteLocalVideo(muted bool) error
	PushEncodedAudio(payload []byte, sampleRate, samplesPerChannel, channels int) error
	PushPCM10msAudio(pcm []byte, sampleRate, samplesPerChannel, channels int) error
	PushEncodedVideo(annexBOrVP8 []byte, codec VideoCodecType, isKeyFrame bool, width, height, fps int, streamType VideoStreamType) error
	SubscribeAudio(remoteUID string) error
	UnsubscribeAudio(remoteUID string) error
	SubscribeVideo(remoteUID string, opts VideoSubOptions) error
	UnsubscribeVideo(remoteUID string) error
	SendIntraRequest(remoteUID string) error
	SendStreamMessage(data []byte) error
	DisconnectAndRelease()
}

// EngineDriver 进程级声网全局引擎单例抽象
type EngineDriver interface {
	Init(cfg config.AgoraConfig) error
	NewConnection(cb SessionCallbacks) (ConnectionDriver, error)
	Shutdown()
}
