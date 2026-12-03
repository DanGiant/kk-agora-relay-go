package bridge

import (
	"strings"
	"sync"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/pool"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
)

// SubscriberHost 解耦 MediaBridge 与外层 Participant / TransportManager 的回调接口
type SubscriberHost interface {
	AddDownlinkTrack(track *webrtc.TrackLocalStaticRTP, onRTCP func([]rtcp.Packet)) error
	RemoveDownlinkTrack(track *webrtc.TrackLocalStaticRTP)
	NegotiatedVideoCodecs() map[agora.VideoCodecType]webrtc.RTPCodecCapability
	SendPublisherPLI(ssrc uint32)
	NotifyStreamState(info protocol.StreamStateInfo)
}

// MediaBridge 单个 Participant 专属的双向音视频桥接总控器（非 SFU，严格 1:1 桥接 Pion ⇄ AgoraSession）
type MediaBridge struct {
	host             SubscriberHost
	agoraSess        *agora.Session
	transcodeLimiter *VideoTranscodeLimiter
	mtu              uint16

	audioDownlink *AudioDownlinkManager

	mu          sync.RWMutex
	closed      bool
	videoRelays map[string]*RemoteVideoRelay
	uplinkStops []chan struct{}
	uplinkSSRCs []uint32
}

func NewMediaBridge(
	host SubscriberHost,
	agoraSess *agora.Session,
	limiter *VideoTranscodeLimiter,
	audioMixMode bool,
	mtu uint16,
) *MediaBridge {
	return &MediaBridge{
		host:             host,
		agoraSess:        agoraSess,
		transcodeLimiter: limiter,
		mtu:              mtu,
		audioDownlink:    NewAudioDownlinkManager(host, audioMixMode),
		videoRelays:      make(map[string]*RemoteVideoRelay),
	}
}

// AttachUplinkTrack 当 Publisher PC 触发 OnTrack 时启动对应的上行中继协程
func (b *MediaBridge) AttachUplinkTrack(track *webrtc.TrackRemote) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	b.uplinkStops = append(b.uplinkStops, stopCh)
	if track.Kind() == webrtc.RTPCodecTypeVideo {
		b.uplinkSSRCs = append(b.uplinkSSRCs, uint32(track.SSRC()))
	}
	b.mu.Unlock()

	if track.Kind() == webrtc.RTPCodecTypeAudio {
		go RunAudioUplinkRelay(track, b.agoraSess, stopCh)
		return
	}
	if strings.EqualFold(track.Kind().String(), "video") {
		go RunVideoUplinkRelay(track, b.agoraSess, b.host.SendPublisherPLI, stopCh)
	}
}

// RequestAllUplinkKeyframes 当收到声网远端 OnIntraRequestReceived 时向浏览器所有上行视频轨发送 PLI
func (b *MediaBridge) RequestAllUplinkKeyframes() {
	b.mu.RLock()
	ssrcs := append([]uint32(nil), b.uplinkSSRCs...)
	b.mu.RUnlock()
	for _, ssrc := range ssrcs {
		b.host.SendPublisherPLI(ssrc)
	}
}

func (b *MediaBridge) EnsureRemoteVideoRelay(remoteUID string, streamType agora.VideoStreamType) *RemoteVideoRelay {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return nil
	}
	if r, ok := b.videoRelays[remoteUID]; ok {
		b.mu.RUnlock()
		r.SetStreamType(streamType)
		return r
	}
	b.mu.RUnlock()

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	if r, ok := b.videoRelays[remoteUID]; ok {
		r.SetStreamType(streamType)
		return r
	}
	r := NewRemoteVideoRelay(remoteUID, streamType, b.mtu, b.host, b.agoraSess, b.transcodeLimiter)
	b.videoRelays[remoteUID] = r
	return r
}

func (b *MediaBridge) RemoveRemoteVideoRelay(remoteUID string) {
	b.mu.Lock()
	r, ok := b.videoRelays[remoteUID]
	if ok {
		delete(b.videoRelays, remoteUID)
	}
	b.mu.Unlock()
	if ok {
		r.Close()
	}
	_ = b.agoraSess.UnsubscribeVideo(remoteUID)
}

func (b *MediaBridge) RemoveRemotePeer(remoteUID string) {
	b.RemoveRemoteVideoRelay(remoteUID)
	b.audioDownlink.RemovePeer(remoteUID)
	_ = b.agoraSess.UnsubscribeAudio(remoteUID)
}

func (b *MediaBridge) HandleEncodedVideoFrame(frame agora.EncodedVideoFrame) {
	b.mu.RLock()
	r, ok := b.videoRelays[frame.RemoteUID]
	b.mu.RUnlock()
	if !ok {
		pool.PutVideoBuffer(frame.Data)
		return
	}
	r.EnqueueEncoded(frame)
}

func (b *MediaBridge) HandleRawYUVVideoFrame(frame agora.RawYUVVideoFrame) {
	b.mu.RLock()
	r, ok := b.videoRelays[frame.RemoteUID]
	b.mu.RUnlock()
	if !ok {
		pool.PutVideoBuffer(frame.Data)
		return
	}
	r.EnqueueRawYUV(frame)
}

func (b *MediaBridge) HandlePlaybackPCM10ms(frame agora.PCM10msAudioFrame) {
	b.audioDownlink.HandlePCM10ms(frame)
}

func (b *MediaBridge) ActiveDownlinkTrackCount() int {
	b.mu.RLock()
	vCount := len(b.videoRelays)
	b.mu.RUnlock()
	return vCount + b.audioDownlink.ActiveTrackCount()
}

func (b *MediaBridge) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	stops := b.uplinkStops
	b.uplinkStops = nil

	relays := make([]*RemoteVideoRelay, 0, len(b.videoRelays))
	for _, r := range b.videoRelays {
		relays = append(relays, r)
	}
	clear(b.videoRelays)
	b.mu.Unlock()

	for _, ch := range stops {
		close(ch)
	}
	for _, r := range relays {
		r.Close()
	}
	b.audioDownlink.Close()
}
