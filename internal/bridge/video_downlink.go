package bridge

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/pool"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
)

type VideoRelayMode uint32

const (
	VideoRelayZeroTranscode VideoRelayMode = iota // L1: 同编码零转码 Payloader + TrackLocalStaticRTP
	VideoRelayTranscodeH264                       // L2: 异构编码 (如 H.265 -> 旧版浏览器) 自动回退转码 H.264
	VideoRelayFallbackAudio                       // 配额耗尽熔断：退订视频，保留纯音频互通
)

// RemoteVideoRelay 单个远端声网用户的视频下行状态机（直通优先 + 按需转码回退）
type RemoteVideoRelay struct {
	remoteUID        string
	mtu              uint16
	host             SubscriberHost
	agoraSess        *agora.Session
	transcodeLimiter *VideoTranscodeLimiter

	mode          atomic.Uint32 // VideoRelayMode
	forceNextIDR  atomic.Bool
	desiredStream atomic.Uint32 // agora.VideoStreamType

	trackMu       sync.Mutex
	rtpTrack      *webrtc.TrackLocalStaticRTP
	trackCodec    agora.VideoCodecType
	payloader     rtp.Payloader
	seqNum        uint16
	baseTimestamp uint32
	firstCapMs    int64
	hasFirstCap   bool

	encodedCh chan agora.EncodedVideoFrame
	yuvCh     chan agora.RawYUVVideoFrame
	stopCh    chan struct{}
	closeOnce sync.Once

	transcoderMu sync.Mutex
	transcoder   YUVToH264Encoder
}

func NewRemoteVideoRelay(
	remoteUID string,
	initialStream agora.VideoStreamType,
	mtu uint16,
	host SubscriberHost,
	agoraSess *agora.Session,
	limiter *VideoTranscodeLimiter,
) *RemoteVideoRelay {
	if mtu == 0 {
		mtu = 1200
	}
	r := &RemoteVideoRelay{
		remoteUID:        remoteUID,
		mtu:              mtu,
		host:             host,
		agoraSess:        agoraSess,
		transcodeLimiter: limiter,
		seqNum:           uint16(rand.Uint32()),
		baseTimestamp:    rand.Uint32(),
		encodedCh:        make(chan agora.EncodedVideoFrame, 32),
		yuvCh:            make(chan agora.RawYUVVideoFrame, 8),
		stopCh:           make(chan struct{}),
	}
	r.mode.Store(uint32(VideoRelayZeroTranscode))
	r.desiredStream.Store(uint32(initialStream))

	// 默认优先以 EncodedFrameOnly=true 发起零解码订阅
	_ = agoraSess.SubscribeVideo(remoteUID, agora.VideoSubOptions{
		StreamType:       initialStream,
		EncodedFrameOnly: true,
	})
	metrics.MediaTracksTotal.WithLabelValues("downlink", "video", "l1_repacket").Inc()
	go r.loop()
	return r
}

func (r *RemoteVideoRelay) EnqueueEncoded(frame agora.EncodedVideoFrame) {
	if VideoRelayMode(r.mode.Load()) != VideoRelayZeroTranscode {
		pool.PutVideoBuffer(frame.Data)
		return
	}
	select {
	case r.encodedCh <- frame:
	default:
		pool.PutVideoBuffer(frame.Data)
		metrics.CgoCallbackDropsTotal.WithLabelValues("video_encoded").Inc()
	}
}

func (r *RemoteVideoRelay) EnqueueRawYUV(frame agora.RawYUVVideoFrame) {
	if VideoRelayMode(r.mode.Load()) != VideoRelayTranscodeH264 {
		pool.PutVideoBuffer(frame.Data)
		return
	}
	select {
	case r.yuvCh <- frame:
	default:
		pool.PutVideoBuffer(frame.Data)
		metrics.CgoCallbackDropsTotal.WithLabelValues("video_yuv").Inc()
	}
}

func (r *RemoteVideoRelay) SetStreamType(st agora.VideoStreamType) {
	r.desiredStream.Store(uint32(st))
	curMode := VideoRelayMode(r.mode.Load())
	if curMode == VideoRelayFallbackAudio {
		return
	}
	encodedOnly := curMode == VideoRelayZeroTranscode
	if !encodedOnly {
		// L2 转码模式下固定优先请求小流以大幅节省 CPU
		st = agora.VideoStreamLow
	}
	_ = r.agoraSess.SubscribeVideo(r.remoteUID, agora.VideoSubOptions{
		StreamType:       st,
		EncodedFrameOnly: encodedOnly,
	})
	r.agoraSess.RequestRemoteKeyframe(r.remoteUID)
}

func (r *RemoteVideoRelay) loop() {
	defer func() {
		curMode := VideoRelayMode(r.mode.Load())
		switch curMode {
		case VideoRelayZeroTranscode:
			metrics.MediaTracksTotal.WithLabelValues("downlink", "video", "l1_repacket").Dec()
		case VideoRelayTranscodeH264:
			metrics.MediaTracksTotal.WithLabelValues("downlink", "video", "l2_transcode").Dec()
		}
		r.releaseTranscoder()
	}()

	for {
		select {
		case <-r.stopCh:
			return

		case encFrame := <-r.encodedCh:
			r.processEncodedFrame(encFrame)
			pool.PutVideoBuffer(encFrame.Data)

		case yuvFrame := <-r.yuvCh:
			r.processRawYUVFrame(&yuvFrame)
			pool.PutVideoBuffer(yuvFrame.Data)
		}
	}
}

func (r *RemoteVideoRelay) processEncodedFrame(frame agora.EncodedVideoFrame) {
	supported := r.host.NegotiatedVideoCodecs()
	capCfg, ok := supported[frame.Codec]
	if ok {
		// 【L1 快速通道】浏览器原生支持该编码，直接切分 RTP 发送，零视频解码！
		if err := r.ensureTrackBound(frame.Codec, capCfg); err != nil {
			return
		}
		r.packetizeAndSend(frame.Data, frame.CaptureTimeMs)
		return
	}

	// 【L2 按需动态转码回退通道】例如远端 Native 强发 H.265，而当前客户端仅支持 H.264 / VP8
	h264Cap, hasH264 := supported[agora.VideoCodecH264]
	if !hasH264 {
		h264Cap = webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeH264,
			ClockRate:   90000,
			SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
		}
	}

	w, h := frame.Width, frame.Height
	if w <= 0 || h <= 0 {
		w, h = 640, 360
	}
	enc, err := r.transcodeLimiter.Acquire(w, h, 15, 500_000)
	if err != nil {
		// 超过单进程转码路数保护上限：熔断视频降级为纯音频，并通知客户端 UI
		r.mode.Store(uint32(VideoRelayFallbackAudio))
		metrics.MediaTracksTotal.WithLabelValues("downlink", "video", "l1_repacket").Dec()
		_ = r.agoraSess.UnsubscribeVideo(r.remoteUID)
		r.host.NotifyStreamState(protocol.StreamStateInfo{
			ParticipantUID: r.remoteUID,
			TrackSID:       protocol.PackTrackID(r.remoteUID, protocol.TrackTypeVideo),
			State:          protocol.StreamStateCodecFallbackAudio,
			Reason:         "remote codec " + frame.Codec.String() + " unsupported by browser and worker transcode quota full",
		})
		return
	}

	r.transcoderMu.Lock()
	r.transcoder = enc
	r.transcoderMu.Unlock()

	if err := r.ensureTrackBound(agora.VideoCodecH264, h264Cap); err != nil {
		r.releaseTranscoder()
		return
	}

	r.mode.Store(uint32(VideoRelayTranscodeH264))
	metrics.MediaTracksTotal.WithLabelValues("downlink", "video", "l1_repacket").Dec()
	metrics.MediaTracksTotal.WithLabelValues("downlink", "video", "l2_transcode").Inc()

	// 重新订阅该远端 UID：切换为小流 + EncodedFrameOnly=false，复用声网 C++ SDK 内置解码器解出 YUV420
	_ = r.agoraSess.UnsubscribeVideo(r.remoteUID)
	_ = r.agoraSess.SubscribeVideo(r.remoteUID, agora.VideoSubOptions{
		StreamType:       agora.VideoStreamLow,
		EncodedFrameOnly: false,
	})
	r.agoraSess.RequestRemoteKeyframe(r.remoteUID)
}

func (r *RemoteVideoRelay) processRawYUVFrame(frame *agora.RawYUVVideoFrame) {
	r.transcoderMu.Lock()
	enc := r.transcoder
	r.transcoderMu.Unlock()
	if enc == nil {
		return
	}

	forceIDR := r.forceNextIDR.Swap(false)
	annexB, _, err := enc.EncodeI420(frame, forceIDR)
	if err != nil || len(annexB) == 0 {
		return
	}
	r.packetizeAndSend(annexB, frame.CaptureTimeMs)
}

func (r *RemoteVideoRelay) ensureTrackBound(codec agora.VideoCodecType, capCfg webrtc.RTPCodecCapability) error {
	r.trackMu.Lock()
	defer r.trackMu.Unlock()

	if r.rtpTrack != nil && r.trackCodec == codec {
		return nil
	}
	if r.rtpTrack != nil {
		r.host.RemoveDownlinkTrack(r.rtpTrack)
		r.rtpTrack = nil
	}

	track, err := webrtc.NewTrackLocalStaticRTP(
		capCfg,
		protocol.PackTrackID(r.remoteUID, protocol.TrackTypeVideo),
		protocol.PackStreamID(r.remoteUID),
	)
	if err != nil {
		return err
	}

	payloader := buildPayloader(codec)
	if err := r.host.AddDownlinkTrack(track, r.handleDownlinkRTCP); err != nil {
		return err
	}

	r.rtpTrack = track
	r.trackCodec = codec
	r.payloader = payloader
	r.forceNextIDR.Store(true)
	r.agoraSess.RequestRemoteKeyframe(r.remoteUID)
	return nil
}

func (r *RemoteVideoRelay) packetizeAndSend(frameBytes []byte, captureTimeMs int64) {
	r.trackMu.Lock()
	track := r.rtpTrack
	payloader := r.payloader
	if track == nil || payloader == nil {
		r.trackMu.Unlock()
		return
	}
	if !r.hasFirstCap {
		r.hasFirstCap = true
		r.firstCapMs = captureTimeMs
	}
	deltaMs := captureTimeMs - r.firstCapMs
	if deltaMs < 0 {
		deltaMs = 0
	}
	// 精确映射声网原始采集时间戳至 90kHz WebRTC 视频时钟，消除网络抖动对音画同步的影响
	rtpTS := r.baseTimestamp + uint32(deltaMs*90)

	chunks := payloader.Payload(r.mtu, frameBytes)
	for i, payload := range chunks {
		r.seqNum++
		pkt := rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				Marker:         i == len(chunks)-1,
				SequenceNumber: r.seqNum,
				Timestamp:      rtpTS,
			},
			Payload: payload,
		}
		_ = track.WriteRTP(&pkt)
	}
	r.trackMu.Unlock()
}

func (r *RemoteVideoRelay) handleDownlinkRTCP(pkts []rtcp.Packet) {
	for _, p := range pkts {
		switch p.(type) {
		case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
			r.forceNextIDR.Store(true)
			r.agoraSess.RequestRemoteKeyframe(r.remoteUID)
			return
		}
	}
}

func (r *RemoteVideoRelay) releaseTranscoder() {
	r.transcoderMu.Lock()
	if r.transcoder != nil {
		r.transcoder.Close()
		r.transcoder = nil
	}
	r.transcoderMu.Unlock()
}

func (r *RemoteVideoRelay) Close() {
	r.closeOnce.Do(func() {
		close(r.stopCh)
		r.trackMu.Lock()
		if r.rtpTrack != nil {
			r.host.RemoveDownlinkTrack(r.rtpTrack)
			r.rtpTrack = nil
		}
		r.trackMu.Unlock()

		for {
			select {
			case f := <-r.encodedCh:
				pool.PutVideoBuffer(f.Data)
			case y := <-r.yuvCh:
				pool.PutVideoBuffer(y.Data)
			default:
				return
			}
		}
	})
}

func buildPayloader(codec agora.VideoCodecType) rtp.Payloader {
	switch codec {
	case agora.VideoCodecVP8:
		return &codecs.VP8Payloader{}
	case agora.VideoCodecH265:
		return &codecs.H265Payloader{}
	case agora.VideoCodecAV1:
		return &codecs.AV1Payloader{}
	default:
		return &codecs.H264Payloader{}
	}
}
