// Package agoraservice 为本地类型校验与未安装声网 Linux C++ 动态库时的 API 兼容层存根。
// 在 Linux x86-64 生产编译机上执行 `make setup-agora-sdk` 后，本目录会被替换为声网官方
// Agora-Golang-Server-SDK (含 libagora_rtc_sdk.so 及 type_convert.go 关键帧回调补丁)。
package agoraservice

type AudioScenarioType int

const (
	AudioScenarioDefault  AudioScenarioType = 0
	AudioScenarioChorus   AudioScenarioType = 7
	AudioScenarioAiServer AudioScenarioType = 9
)

type ApmMode int

const (
	ApmModeOff ApmMode = 0
	ApmModeOn  ApmMode = 1
)

type ClientRole int

const (
	ClientRoleBroadcaster ClientRole = 1
	ClientRoleAudience    ClientRole = 2
)

type ChannelProfile int

const (
	ChannelProfileCommunication    ChannelProfile = 0
	ChannelProfileLiveBroadcasting ChannelProfile = 1
)

type AudioPublishType int

const (
	AudioPublishTypeNoPublish  AudioPublishType = 0
	AudioPublishTypePcm        AudioPublishType = 1
	AudioPublishTypeEncodedPcm AudioPublishType = 2
)

type VideoPublishType int

const (
	VideoPublishTypeNoPublish    VideoPublishType = 0
	VideoPublishTypeYuv          VideoPublishType = 1
	VideoPublishTypeEncodedImage VideoPublishType = 2
)

type EncryptionMode int

const (
	EncryptionModeAes128Xts  EncryptionMode = 1
	EncryptionModeSm4128Ecb  EncryptionMode = 4
	EncryptionModeAes128Gcm2 EncryptionMode = 7
	EncryptionModeAes256Gcm2 EncryptionMode = 8
)

type AudioCodecType int

const (
	AudioCodecOpus AudioCodecType = 1
)

type VideoCodecType int

const (
	VideoCodecVp8  VideoCodecType = 1
	VideoCodecH264 VideoCodecType = 2
	VideoCodecH265 VideoCodecType = 3
	VideoCodecAv1  VideoCodecType = 12
)

type VideoFrameType int

const (
	VideoFrameKeyFrame   VideoFrameType = 3
	VideoFrameDeltaFrame VideoFrameType = 4
)

type VideoStreamType int

const (
	VideoStreamHigh VideoStreamType = 0
	VideoStreamLow  VideoStreamType = 1
)

type RawAudioFrameOpModeType int

const (
	RawAudioFrameOpModeReadOnly RawAudioFrameOpModeType = 0
)

type AgoraServiceConfig struct {
	AppId                string
	EnableAudioProcessor bool
	EnableAudioDevice    bool
	EnableVideo          bool
	UseStringUid         bool
	AudioScenario        AudioScenarioType
	APMModel             ApmMode
	IdleMode             bool
	LogPath              string
}

func NewAgoraServiceConfig() *AgoraServiceConfig {
	return &AgoraServiceConfig{
		EnableAudioProcessor: true,
		IdleMode:             true,
	}
}

func Initialize(_ *AgoraServiceConfig) int { return -1 }
func Release() int                         { return 0 }

type RtcConnectionConfig struct {
	AutoSubscribeAudio bool
	AutoSubscribeVideo bool
	ClientRole         ClientRole
	ChannelProfile     ChannelProfile
}

type RtcConnectionPublishConfig struct {
	IsPublishAudio   bool
	AudioPublishType AudioPublishType
	IsPublishVideo   bool
	VideoPublishType VideoPublishType
}

func NewRtcConnectionPublishConfig() *RtcConnectionPublishConfig {
	return &RtcConnectionPublishConfig{}
}

type EncryptionConfig struct {
	EncryptionMode              EncryptionMode
	EncryptionKey               string
	EncryptionKdfSalt           []byte
	DatastreamEncryptionEnabled bool
}

type EncodedAudioFrameInfo struct {
	Codec             AudioCodecType
	SampleRateHz      int
	SamplesPerChannel int
	NumberOfChannels  int
}

type EncodedVideoFrameInfo struct {
	CodecType       VideoCodecType
	Width           int
	Height          int
	FramesPerSecond int
	FrameType       VideoFrameType
	StreamType      VideoStreamType
	CaptureTimeMs   int64
}

type VideoFrame struct {
	Width        int32
	Height       int32
	YStride      int32
	UStride      int32
	VStride      int32
	YBuffer      []byte
	UBuffer      []byte
	VBuffer      []byte
	RenderTimeMs int64
}

type AudioFrame struct {
	SamplesPerChannel int
	BytesPerSample    int
	Channels          int
	SamplesPerSec     int
	Buffer            []byte
}

type VideoSubscriptionOptions struct {
	StreamType       VideoStreamType
	EncodedFrameOnly bool
}

type RtcConnectionInfo struct{}
type RemoteAudioTrack struct{}
type RemoteVideoTrack struct{}

type LocalVideoTrackStats struct {
	TargetMediaBitrateBps int
}

type AudioVolumeInfo struct {
	UserId string
	Volume int
}

type RtcConnectionObserver struct {
	OnConnected              func(con *RtcConnection, conInfo *RtcConnectionInfo, reason int)
	OnDisconnected           func(con *RtcConnection, conInfo *RtcConnectionInfo, reason int)
	OnEncryptionError        func(con *RtcConnection, errorType int)
	OnAIQoSCapabilityMissing func(con *RtcConnection, defaultFallbackSenario int) int
	OnUserJoined             func(con *RtcConnection, uid string)
	OnUserLeft               func(con *RtcConnection, uid string, reason int)
}

type LocalUserObserver struct {
	OnIntraRequestReceived       func(localUser *LocalUser)
	OnLocalVideoTrackStatistics  func(localUser *LocalUser, stats *LocalVideoTrackStats)
	OnUserAudioTrackStateChanged func(localUser *LocalUser, userId string, remoteAudioTrack *RemoteAudioTrack, state int, reason int, elapsed int)
	OnUserVideoTrackStateChanged func(localUser *LocalUser, userId string, remoteVideoTrack *RemoteVideoTrack, state int, reason int, elapsed int)
	OnAudioVolumeIndication      func(localUser *LocalUser, speakers []*AudioVolumeInfo, totalVolume int)
	OnStreamMessage              func(localUser *LocalUser, userId string, streamId int, data []byte)
}

type VideoEncodedFrameObserver struct {
	OnEncodedVideoFrame func(uid string, imageBuffer []byte, frameInfo *EncodedVideoFrameInfo) bool
}

type VideoFrameObserver struct {
	OnFrame func(channelId string, userId string, frame *VideoFrame) bool
}

type AudioFrameObserver struct {
	OnPlaybackAudioFrameBeforeMixing func(localUser *LocalUser, channelId string, userId string, frame *AudioFrame) bool
	OnPlaybackAudioFrame             func(localUser *LocalUser, channelId string, frame *AudioFrame) bool
}

type AgoraParameter struct{}

func (p *AgoraParameter) SetParameters(_ string) int { return 0 }

type LocalUser struct{}

func (u *LocalUser) RegisterObserver(_ *LocalUserObserver) int                           { return 0 }
func (u *LocalUser) RegisterVideoEncodedFrameObserver(_ *VideoEncodedFrameObserver) int { return 0 }
func (u *LocalUser) RegisterVideoFrameObserver(_ *VideoFrameObserver) int               { return 0 }
func (u *LocalUser) SetPlaybackAudioFrameBeforeMixingParameters(_, _ int) int           { return 0 }
func (u *LocalUser) SetPlaybackAudioFrameParameters(_, _ int, _ RawAudioFrameOpModeType, _ int) int {
	return 0
}
func (u *LocalUser) SetAudioVolumeIndicationParameters(_, _ int, _ bool) int { return 0 }
func (u *LocalUser) SubscribeAudio(_ string) int                             { return 0 }
func (u *LocalUser) UnsubscribeAudio(_ string) int                           { return 0 }
func (u *LocalUser) SubscribeVideo(_ string, _ *VideoSubscriptionOptions) int {
	return 0
}
func (u *LocalUser) UnsubscribeVideo(_ string) int { return 0 }

type RtcConnection struct {
	localUser LocalUser
	param     AgoraParameter
}

func NewRtcConnection(_ *RtcConnectionConfig, _ *RtcConnectionPublishConfig) *RtcConnection {
	return &RtcConnection{}
}

func (c *RtcConnection) GetLocalUser() *LocalUser         { return &c.localUser }
func (c *RtcConnection) GetAgoraParameter() *AgoraParameter { return &c.param }
func (c *RtcConnection) RegisterObserver(_ *RtcConnectionObserver) int {
	return 0
}
func (c *RtcConnection) RegisterAudioFrameObserver(_ *AudioFrameObserver, _ int, _ any) int {
	return 0
}
func (c *RtcConnection) EnableEncryption(_ int, _ *EncryptionConfig) int { return 0 }
func (c *RtcConnection) Connect(_, _, _ string) int                      { return 0 }
func (c *RtcConnection) Disconnect() int                                 { return 0 }
func (c *RtcConnection) Release()                                        {}
func (c *RtcConnection) RenewToken(_ string) int                         { return 0 }
func (c *RtcConnection) PublishAudio() int                               { return 0 }
func (c *RtcConnection) UnpublishAudio() int                             { return 0 }
func (c *RtcConnection) PublishVideo() int                               { return 0 }
func (c *RtcConnection) UnpublishVideo() int                             { return 0 }
func (c *RtcConnection) PushAudioEncodedData(_ []byte, _ *EncodedAudioFrameInfo) int {
	return 0
}
func (c *RtcConnection) PushAudioPcmData(_ []byte, _, _, _ int) int { return 0 }
func (c *RtcConnection) PushVideoEncodedData(_ []byte, _ *EncodedVideoFrameInfo) int {
	return 0
}
func (c *RtcConnection) SendIntraRequest(_ string) int        { return 0 }
func (c *RtcConnection) CreateDataStream(_, _ bool) (int, int) { return 1, 0 }
func (c *RtcConnection) SendStreamMessage(_ int, _ []byte) int { return 0 }
