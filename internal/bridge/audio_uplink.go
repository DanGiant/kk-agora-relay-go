package bridge

import (
	"encoding/binary"
	"strings"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
	"github.com/pion/webrtc/v4"
)

// RunAudioUplinkRelay 上行音频管线：
// 1. 默认路径 (L0 净荷直通): H5 Opus RTP -> 零解码直推 PushEncodedOpus
// 2. 兜底路径 (L2 按需转码): 老旧终端 G.711 PCMU/PCMA -> 查表解码并重采样为 48kHz 10ms PCM -> PushPCM10ms
func RunAudioUplinkRelay(track *webrtc.TrackRemote, agoraSess *agora.Session, stopCh <-chan struct{}) {
	mime := strings.ToLower(track.Codec().MimeType)
	isOpus := strings.Contains(mime, "opus")

	modeLabel := "l0_direct"
	if !isOpus {
		modeLabel = "l2_transcode"
	}
	metrics.MediaTracksTotal.WithLabelValues("uplink", "audio", modeLabel).Inc()
	defer metrics.MediaTracksTotal.WithLabelValues("uplink", "audio", modeLabel).Dec()

	isALaw := strings.Contains(mime, "pcma")
	var pcm48kAccum []byte
	if !isOpus {
		pcm48kAccum = make([]byte, 0, 1920)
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
			continue
		}

		if isOpus {
			// 【L0 快速路径】Opus RTP 净荷零解码直推声网频道
			samples, channels, ok := ParseOpusRTPPayload(pkt.Payload)
			if !ok {
				samples = 960
				channels = 1
			}
			_ = agoraSess.PushEncodedOpus(pkt.Payload, 48000, samples, channels)
			continue
		}

		// 【L2 兜底路径】G.711 (8kHz) 查表解码并 6 倍线性插值至 48kHz 单声道 10ms (960B) 推送
		for _, code := range pkt.Payload {
			var sample int16
			if isALaw {
				sample = decodeALaw(code)
			} else {
				sample = decodeULaw(code)
			}
			// 8kHz -> 48kHz (1 sample 扩展为 6 samples)
			for k := 0; k < 6; k++ {
				var b [2]byte
				binary.LittleEndian.PutUint16(b[:], uint16(sample))
				pcm48kAccum = append(pcm48kAccum, b[0], b[1])
			}
			for len(pcm48kAccum) >= 960 {
				_ = agoraSess.PushPCM10ms(pcm48kAccum[:960], 48000, 480, 1)
				pcm48kAccum = append(pcm48kAccum[:0], pcm48kAccum[960:]...)
			}
		}
	}
}

// decodeULaw ITU-T G.711 mu-law 标准解码
func decodeULaw(uVal byte) int16 {
	uVal = ^uVal
	t := ((int16(uVal&0x0F) << 3) + 0x84) << ((uVal & 0x70) >> 4)
	if (uVal & 0x80) != 0 {
		return 0x84 - t
	}
	return t - 0x84
}

// decodeALaw ITU-T G.711 A-law 标准解码
func decodeALaw(aVal byte) int16 {
	aVal ^= 0x55
	t := int16(aVal&0x0F) << 4
	seg := (aVal & 0x70) >> 4
	switch seg {
	case 0:
		t += 8
	case 1:
		t += 0x108
	default:
		t += 0x108
		t <<= seg - 1
	}
	if (aVal & 0x80) != 0 {
		return t
	}
	return -t
}
