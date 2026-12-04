package protocol

// SignalTarget 标识双 PeerConnection 目标通道（借鉴 livekit-server SignalTarget）
type SignalTarget string

const (
	SignalTargetPublisher  SignalTarget = "PUBLISHER"
	SignalTargetSubscriber SignalTarget = "SUBSCRIBER"
)

type TrackType string

const (
	TrackTypeAudio TrackType = "AUDIO"
	TrackTypeVideo TrackType = "VIDEO"
	TrackTypeData  TrackType = "DATA"
)

type VideoQuality string

const (
	VideoQualityLow    VideoQuality = "LOW"
	VideoQualityMedium VideoQuality = "MEDIUM"
	VideoQualityHigh   VideoQuality = "HIGH"
	VideoQualityOff    VideoQuality = "OFF"
)

type StreamState string

const (
	StreamStateActive             StreamState = "ACTIVE"
	StreamStatePaused             StreamState = "PAUSED"
	StreamStateCodecFallbackAudio StreamState = "CODEC_FALLBACK_AUDIO"
)

type SessionDescription struct {
	Type           string       `json:"type"` // "offer" | "answer"
	SDP            string       `json:"sdp"`
	Target         SignalTarget `json:"target,omitempty"`
	NegotiationSeq uint64       `json:"negotiationSeq,omitempty"`
}

type TrickleMessage struct {
	Target        SignalTarget `json:"target"`
	CandidateInit string       `json:"candidateInit"`
}

type ICEServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username,omitempty"`
	Credential string   `json:"credential,omitempty"`
}

type SimulcastLayer struct {
	Quality    VideoQuality `json:"quality"`
	Width      uint32       `json:"width,omitempty"`
	Height     uint32       `json:"height,omitempty"`
	MaxBitrate uint32       `json:"maxBitrate,omitempty"`
	MaxFPS     uint32       `json:"maxFps,omitempty"`
	RID        string       `json:"rid,omitempty"`
}

type TrackInfo struct {
	SID      string           `json:"sid"`
	CID      string           `json:"cid,omitempty"`
	Type     TrackType        `json:"type"`
	Name     string           `json:"name,omitempty"`
	Muted    bool             `json:"muted"`
	Width    uint32           `json:"width,omitempty"`
	Height   uint32           `json:"height,omitempty"`
	MimeType string           `json:"mimeType,omitempty"`
	Layers   []SimulcastLayer `json:"layers,omitempty"`
}

type ParticipantInfo struct {
	SID         string      `json:"sid"`
	UID         string      `json:"uid"`
	State       string      `json:"state"`
	Tracks      []TrackInfo `json:"tracks,omitempty"`
	IsPublisher bool        `json:"isPublisher"`
}

type JoinResponse struct {
	ParticipantSID    string              `json:"participantSid"`
	ChannelID         string              `json:"channelId"`
	UID               string              `json:"uid"`
	SubscriberPrimary bool                `json:"subscriberPrimary"`
	ICEServers        []ICEServer         `json:"iceServers"`
	SubscriberOffer   *SessionDescription `json:"subscriberOffer,omitempty"`
	OtherParticipants []ParticipantInfo   `json:"otherParticipants,omitempty"`
	PingIntervalSec   int                 `json:"pingIntervalSec"`
	PingTimeoutSec    int                 `json:"pingTimeoutSec"`
	ServerVersion     string              `json:"serverVersion"`
}

type AddTrackRequest struct {
	CID    string           `json:"cid"`
	Name   string           `json:"name,omitempty"`
	Type   TrackType        `json:"type"`
	Width  uint32           `json:"width,omitempty"`
	Height uint32           `json:"height,omitempty"`
	Muted  bool             `json:"muted"`
	Layers []SimulcastLayer `json:"layers,omitempty"`
}

type TrackPublishedResponse struct {
	CID   string    `json:"cid"`
	Track TrackInfo `json:"track"`
}

type MuteTrackRequest struct {
	SID   string    `json:"sid"`
	Type  TrackType `json:"type"`
	Muted bool      `json:"muted"`
}

type UpdateSubscription struct {
	RemoteUIDs     []string     `json:"remoteUids"`
	SubscribeAudio bool         `json:"subscribeAudio"`
	SubscribeVideo bool         `json:"subscribeVideo"`
	VideoQuality   VideoQuality `json:"videoQuality,omitempty"`
}

type UpdateTrackSettings struct {
	RemoteUID string       `json:"remoteUid"`
	Disabled  bool         `json:"disabled"`
	Quality   VideoQuality `json:"quality"`
	FPS       uint32       `json:"fps,omitempty"`
}

type ParticipantUpdate struct {
	Participants []ParticipantInfo `json:"participants"`
}

type SpeakerInfo struct {
	UID    string  `json:"uid"`
	Level  float32 `json:"level"`
	Active bool    `json:"active"`
}

type SpeakersChanged struct {
	Speakers []SpeakerInfo `json:"speakers"`
}

type SubscribedQualityUpdate struct {
	TrackSID         string           `json:"trackSid"`
	TargetBitrateBps uint32           `json:"targetBitrateBps"`
	SubscribedLayers []SimulcastLayer `json:"subscribedLayers,omitempty"`
}

type StreamStateInfo struct {
	ParticipantUID string      `json:"participantUid"`
	TrackSID       string      `json:"trackSid"`
	State          StreamState `json:"state"`
	Reason         string      `json:"reason,omitempty"`
}

type StreamStateUpdate struct {
	StreamStates []StreamStateInfo `json:"streamStates"`
}

type SyncState struct {
	SubscriberAnswer *SessionDescription `json:"subscriberAnswer,omitempty"`
	PublishedTracks  []AddTrackRequest   `json:"publishedTracks,omitempty"`
	LastReceivedSeq  uint64              `json:"lastReceivedSeq"`
}

type LeaveMessage struct {
	CanReconnect bool   `json:"canReconnect"`
	Reason       string `json:"reason,omitempty"`
}

type PingMessage struct {
	Timestamp int64 `json:"timestamp"`
	RTT       int64 `json:"rtt,omitempty"`
}

type PongMessage struct {
	LastPingTimestamp int64 `json:"lastPingTimestamp"`
	Timestamp         int64 `json:"timestamp"`
}

// JoinRequest 客户端建立 WebSocket 后必须发送的第一条信令（新会话与闪断重连均需要）。
// 声网 rtcToken 由业务系统签发并随 gatewayJwt 一同下发，客户端在此处交给中继，中继不向业务系统取 Token。
type JoinRequest struct {
	AppID    string `json:"appId"`    // 必须与中继配置的声网 App ID 一致
	RTCToken string `json:"rtcToken"` // 声网 RTC Token，uid 与 gatewayJwt 的 uid 必须一致
}

// SignalRequest 客户端上行信令统一信封
type SignalRequest struct {
	ReqID           uint64               `json:"reqId,omitempty"`
	Join            *JoinRequest         `json:"join,omitempty"`
	Offer           *SessionDescription  `json:"offer,omitempty"`
	Answer          *SessionDescription  `json:"answer,omitempty"`
	Trickle         *TrickleMessage      `json:"trickle,omitempty"`
	AddTrack        *AddTrackRequest     `json:"addTrack,omitempty"`
	Mute            *MuteTrackRequest    `json:"mute,omitempty"`
	Subscription    *UpdateSubscription  `json:"subscription,omitempty"`
	TrackSetting    *UpdateTrackSettings `json:"trackSetting,omitempty"`
	SyncState       *SyncState           `json:"syncState,omitempty"`
	RefreshRTCToken string               `json:"refreshRtcToken,omitempty"` // 业务侧重新签发的新声网 rtcToken，用于 RenewToken
	Leave           *LeaveMessage        `json:"leave,omitempty"`
	Ping            *PingMessage         `json:"ping,omitempty"`
}

// SignalResponse 服务端下行信令统一信封
type SignalResponse struct {
	SeqID             uint64                   `json:"seqId,omitempty"`
	Join              *JoinResponse            `json:"join,omitempty"`
	Offer             *SessionDescription      `json:"offer,omitempty"`
	Answer            *SessionDescription      `json:"answer,omitempty"`
	Trickle           *TrickleMessage          `json:"trickle,omitempty"`
	TrackPublished    *TrackPublishedResponse  `json:"trackPublished,omitempty"`
	Update            *ParticipantUpdate       `json:"update,omitempty"`
	SpeakersChanged   *SpeakersChanged         `json:"speakersChanged,omitempty"`
	SubscribedQuality *SubscribedQualityUpdate `json:"subscribedQuality,omitempty"`
	StreamStateUpdate *StreamStateUpdate       `json:"streamStateUpdate,omitempty"`
	Mute              *MuteTrackRequest        `json:"mute,omitempty"`
	Leave             *LeaveMessage            `json:"leave,omitempty"`
	Pong              *PongMessage             `json:"pong,omitempty"`
	Error             string                   `json:"error,omitempty"`
}

// WorkerStatusReport Worker 向 Dispatcher 上报的实时负载与会话锚定快照
type WorkerStatusReport struct {
	WorkerID               string   `json:"workerId"`
	UDSPath                string   `json:"udsPath"`
	HTTPAddr               string   `json:"httpAddr,omitempty"`
	UDPPort                int      `json:"udpPort"`
	TCPPort                int      `json:"tcpPort"`
	ActiveParticipants     int      `json:"activeParticipants"`
	ActiveDownlinkTracks   int      `json:"activeDownlinkTracks"`
	ActiveVideoTranscoders int      `json:"activeVideoTranscoders"`
	MaxParticipants        int      `json:"maxParticipants"`
	Draining               bool     `json:"draining"`
	LoadScore              float64  `json:"loadScore"`
	UpdatedAtUnixMs        int64    `json:"updatedAtUnixMs"`
	ParticipantSIDs        []string `json:"participantSids"`

	// 入口带宽（SD-RTN -> 网关）：每个 Participant 独占一条声网连接，同一路远端流被 k 个本地订阅方各拉一次
	IngressBitrateBps          int64 `json:"ingressBitrateBps"`          // Σ 全部订阅的码率
	IngressDuplicateBitrateBps int64 `json:"ingressDuplicateBitrateBps"` // 其中因同频道重复拉取同一路流而多出的部分（信息项，不计入评分）
	MaxIngressBitrateBps       int64 `json:"maxIngressBitrateBps"`       // 软上限，0 表示不限制
}

// 负载评分权重
const (
	loadWeightParticipant = 1.0
	loadWeightDownlink    = 0.25
	loadWeightTranscoder  = 4.0
	loadWeightIngressMbps = 0.5 // 每 1 Mbps 入口带宽折算的评分
)

// ComputeLoadScore 按多维权重计算 Worker 实时负载评分
func (r *WorkerStatusReport) ComputeLoadScore() float64 {
	return loadWeightParticipant*float64(r.ActiveParticipants) +
		loadWeightDownlink*float64(r.ActiveDownlinkTracks) +
		loadWeightTranscoder*float64(r.ActiveVideoTranscoders) +
		loadWeightIngressMbps*float64(r.IngressBitrateBps)/1e6
}

// IngressFull 入口带宽是否已达软上限（达到后 Dispatcher 不再向该 Worker 分配新会话）
func (r *WorkerStatusReport) IngressFull() bool {
	return r.MaxIngressBitrateBps > 0 && r.IngressBitrateBps >= r.MaxIngressBitrateBps
}
