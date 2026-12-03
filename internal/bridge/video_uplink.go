package bridge

import (
	"bytes"
	"strings"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/pool"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
)

var annexBStartCode = []byte{0x00, 0x00, 0x00, 0x01}

// RunVideoUplinkRelay 上行视频管线（L1 零转码 RTP 解包组帧直推声网）：
// - 自动识别 Simulcast RID ("q" / "l" 映射小流，其余映射大流)
// - 严格追踪 RTP SequenceNumber 连续性：一旦发生不可恢复丢包，立即丢弃残帧并进入 WaitKeyframe 态请求 PLI，绝不推送破损 P 帧
// - H.264 自动缓存 SPS/PPS 并在 IDR 帧头部补齐 Annex-B 参数集
func RunVideoUplinkRelay(
	track *webrtc.TrackRemote,
	agoraSess *agora.Session,
	requestPLI func(ssrc uint32),
	stopCh <-chan struct{},
) {
	mime := strings.ToLower(track.Codec().MimeType)
	var codecType agora.VideoCodecType
	switch {
	case strings.Contains(mime, "h264"):
		codecType = agora.VideoCodecH264
	case strings.Contains(mime, "vp8"):
		codecType = agora.VideoCodecVP8
	case strings.Contains(mime, "h265") || strings.Contains(mime, "hevc"):
		codecType = agora.VideoCodecH265
	case strings.Contains(mime, "av1"):
		codecType = agora.VideoCodecAV1
	default:
		return
	}

	rid := strings.ToLower(track.RID())
	streamType := agora.VideoStreamHigh
	if rid == "q" || rid == "l" || rid == "low" {
		streamType = agora.VideoStreamLow
	}

	metrics.MediaTracksTotal.WithLabelValues("uplink", "video", "l1_repacket").Inc()
	defer metrics.MediaTracksTotal.WithLabelValues("uplink", "video", "l1_repacket").Dec()

	ssrc := uint32(track.SSRC())
	requestPLI(ssrc) // 新轨挂载立即请求首帧关键帧

	var (
		hasLastSeq      bool
		lastSeq         uint16
		currentRTPTS    uint32
		hasCurrentFrame bool
		waitingKeyframe = true
		frameHasIDR     bool

		h264Depkt codecs.H264Packet
		vp8Depkt  codecs.VP8Packet
		cachedSPS []byte
		cachedPPS []byte
		frameBuf  = pool.GetVideoBuffer(pool.MediumVideoFrameSize)

		fpsCount      int
		currentFPS    = 24
		fpsWindowTick = time.Now()
	)
	defer func() {
		pool.PutVideoBuffer(frameBuf)
	}()

	resetBrokenFrame := func() {
		frameBuf = frameBuf[:0]
		hasCurrentFrame = false
		frameHasIDR = false
		if !waitingKeyframe {
			waitingKeyframe = true
		}
		metrics.UplinkDropWaitKeyframeTotal.Inc()
		requestPLI(ssrc)
	}

	flushAssembledFrame := func() {
		if len(frameBuf) == 0 {
			hasCurrentFrame = false
			frameHasIDR = false
			return
		}
		if waitingKeyframe && !frameHasIDR {
			frameBuf = frameBuf[:0]
			hasCurrentFrame = false
			metrics.UplinkDropWaitKeyframeTotal.Inc()
			return
		}
		if frameHasIDR {
			waitingKeyframe = false
		}

		fpsCount++
		if elapsed := time.Since(fpsWindowTick); elapsed >= time.Second {
			currentFPS = max(5, min(60, int(float64(fpsCount)/elapsed.Seconds())))
			fpsCount = 0
			fpsWindowTick = time.Now()
		}

		outPayload := frameBuf
		var prependedBuf []byte
		if codecType == agora.VideoCodecH264 && frameHasIDR && len(cachedSPS) > 0 && len(cachedPPS) > 0 {
			if !containsH264SPS(frameBuf) {
				prependedBuf = pool.GetVideoBuffer(len(cachedSPS) + len(cachedPPS) + len(frameBuf) + 16)
				prependedBuf = append(prependedBuf, annexBStartCode...)
				prependedBuf = append(prependedBuf, cachedSPS...)
				prependedBuf = append(prependedBuf, annexBStartCode...)
				prependedBuf = append(prependedBuf, cachedPPS...)
				prependedBuf = append(prependedBuf, frameBuf...)
				outPayload = prependedBuf
			}
		}

		_ = agoraSess.PushEncodedVideo(outPayload, codecType, frameHasIDR, 0, 0, currentFPS, streamType)

		if prependedBuf != nil {
			pool.PutVideoBuffer(prependedBuf)
		}
		frameBuf = frameBuf[:0]
		hasCurrentFrame = false
		frameHasIDR = false
	}

	for {
		select {
		case <-stopCh:
			return
		default:
		}

		pkt, _, err := track.ReadRTP()
		if err != nil {
			return
		}
		if len(pkt.Payload) == 0 {
			hasLastSeq = true
			lastSeq = pkt.SequenceNumber
			continue
		}

		// 检测 RTP 序号跳变（Pion NACK 重传超时后仍缺包）
		if hasLastSeq && pkt.SequenceNumber != lastSeq+1 {
			lastSeq = pkt.SequenceNumber
			resetBrokenFrame()
			continue
		}
		hasLastSeq = true
		lastSeq = pkt.SequenceNumber

		// 时间戳切换代表上一帧未带 Marker 但已结束
		if hasCurrentFrame && pkt.Timestamp != currentRTPTS {
			flushAssembledFrame()
		}
		currentRTPTS = pkt.Timestamp
		hasCurrentFrame = true

		switch codecType {
		case agora.VideoCodecH264:
			naluBytes, err := h264Depkt.Unmarshal(pkt.Payload)
			if err != nil {
				resetBrokenFrame()
				continue
			}
			sps, pps, hasIDR := inspectAnnexBNALUs(naluBytes)
			if len(sps) > 0 {
				cachedSPS = append(cachedSPS[:0], sps...)
			}
			if len(pps) > 0 {
				cachedPPS = append(cachedPPS[:0], pps...)
			}
			if hasIDR {
				frameHasIDR = true
			}
			frameBuf = append(frameBuf, naluBytes...)

		case agora.VideoCodecVP8:
			vp8Bytes, err := vp8Depkt.Unmarshal(pkt.Payload)
			if err != nil {
				resetBrokenFrame()
				continue
			}
			if vp8Depkt.S == 1 && vp8Depkt.PID == 0 && len(vp8Bytes) > 0 && (vp8Bytes[0]&0x01) == 0 {
				frameHasIDR = true
			}
			frameBuf = append(frameBuf, vp8Bytes...)

		default:
			// H.265 / AV1 原始负载重组
			if !hasCurrentFrame || len(frameBuf) == 0 {
				frameHasIDR = true // 首包交由远端解码器校验随机访问点
			}
			frameBuf = append(frameBuf, pkt.Payload...)
		}

		if pkt.Marker {
			flushAssembledFrame()
		}
	}
}

// inspectAnnexBNALUs 扫描 Annex-B 码流提取 SPS(7)、PPS(8) 并判定是否包含 IDR(5)
func inspectAnnexBNALUs(data []byte) (sps []byte, pps []byte, hasIDR bool) {
	parts := bytes.Split(data, annexBStartCode)
	for _, nalu := range parts {
		// 兼容 3 字节起始码 0x00 0x00 0x01
		for len(nalu) > 0 {
			idx := bytes.Index(nalu, []byte{0x00, 0x00, 0x01})
			var unit []byte
			if idx >= 0 {
				unit = nalu[:idx]
				nalu = nalu[idx+3:]
			} else {
				unit = nalu
				nalu = nil
			}
			if len(unit) == 0 {
				continue
			}
			naluType := unit[0] & 0x1F
			switch naluType {
			case 5:
				hasIDR = true
			case 7:
				sps = unit
			case 8:
				pps = unit
			}
		}
	}
	return sps, pps, hasIDR
}

func containsH264SPS(data []byte) bool {
	sps, _, _ := inspectAnnexBNALUs(data)
	return len(sps) > 0
}
