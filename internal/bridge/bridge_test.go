package bridge

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/pool"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v4"
)

func TestParseOpusRTPPayload(t *testing.T) {
	// TOC 0xF8 = config 31 (CELT FB 20ms), mono, 1 frame -> 960 samples
	samples, ch, ok := ParseOpusRTPPayload([]byte{0xF8, 0x01, 0x02})
	if !ok || samples != 960 || ch != 1 {
		t.Fatalf("unexpected 20ms mono result: ok=%v samples=%d ch=%d", ok, samples, ch)
	}

	// TOC 0x4C = config 9 (SILK WB 20ms), stereo (s=1), 1 frame -> 960 samples, 2ch
	samples, ch, ok = ParseOpusRTPPayload([]byte{0x4C, 0x11})
	if !ok || samples != 960 || ch != 2 {
		t.Fatalf("unexpected 20ms stereo result: ok=%v samples=%d ch=%d", ok, samples, ch)
	}

	// TOC 0x50 = config 10 (SILK WB 40ms), mono, 1 frame -> 1920 samples
	samples, ch, ok = ParseOpusRTPPayload([]byte{0x50, 0x22})
	if !ok || samples != 1920 || ch != 1 {
		t.Fatalf("unexpected 40ms mono result: ok=%v samples=%d ch=%d", ok, samples, ch)
	}
}

func TestIntraRequestThrottlerCoalescing(t *testing.T) {
	var count atomic.Int32
	throttler := agora.NewIntraRequestThrottler(func(_ string) {
		count.Add(1)
	})
	defer throttler.Close()

	// 连续突发 5 次 PLI：首帧立即发送 (count=1)，其余合并为 1s 后补发 1 次 (最终 count=2)
	for i := 0; i < 5; i++ {
		throttler.Request("remote_1001")
	}
	if got := count.Load(); got != 1 {
		t.Fatalf("expected immediate single send, got %d", got)
	}

	time.Sleep(1150 * time.Millisecond)
	if got := count.Load(); got != 2 {
		t.Fatalf("expected coalesced trailing send (total 2), got %d", got)
	}
}

type mockSubHost struct {
	mu          sync.Mutex
	addedTracks []*webrtc.TrackLocalStaticRTP
	states      []protocol.StreamStateInfo
	supported   map[agora.VideoCodecType]webrtc.RTPCodecCapability
}

func (m *mockSubHost) AddDownlinkTrack(track *webrtc.TrackLocalStaticRTP, _ func([]rtcp.Packet)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.addedTracks = append(m.addedTracks, track)
	return nil
}

func (m *mockSubHost) RemoveDownlinkTrack(_ *webrtc.TrackLocalStaticRTP) {}

func (m *mockSubHost) NegotiatedVideoCodecs() map[agora.VideoCodecType]webrtc.RTPCodecCapability {
	return m.supported
}

func (m *mockSubHost) SendPublisherPLI(_ uint32) {}

func (m *mockSubHost) NotifyStreamState(info protocol.StreamStateInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.states = append(m.states, info)
}

func TestVideoDownlinkPassThroughAndH265Fallback(t *testing.T) {
	engine := agora.NewDefaultEngine()
	_ = engine.Init(config.AgoraConfig{})

	var recvFrames atomic.Int32
	sessA, err := agora.NewSession(engine, "ch_test", "userA", false, agora.SessionCallbacks{})
	if err != nil {
		t.Fatal(err)
	}
	defer sessA.Close()
	_ = sessA.Connect("test-token", &kms.ChannelCredentials{EncryptionMode: kms.EncryptionNone})

	host := &mockSubHost{
		supported: map[agora.VideoCodecType]webrtc.RTPCodecCapability{
			agora.VideoCodecH264: {MimeType: webrtc.MimeTypeH264, ClockRate: 90000},
		},
	}
	limiter := NewVideoTranscodeLimiter(2)
	relay := NewRemoteVideoRelay("userB", agora.VideoStreamHigh, 1200, host, sessA, limiter)
	defer relay.Close()

	// 1. 测试同编码 H.264 命中 L1 零转码快速通道
	relay.EnqueueEncoded(agora.EncodedVideoFrame{
		RemoteUID:     "userB",
		Data:          pool.CopyVideoBuffer(minimalIDR),
		Codec:         agora.VideoCodecH264,
		IsKeyFrame:    true,
		CaptureTimeMs: 100,
	})
	time.Sleep(60 * time.Millisecond)
	if VideoRelayMode(relay.mode.Load()) != VideoRelayZeroTranscode {
		t.Fatalf("expected L1 zero-transcode mode for H.264")
	}
	if limiter.ActiveCount() != 0 {
		t.Fatalf("expected 0 active transcoders during L1 pass-through")
	}

	// 2. 测试远端突然切为 H.265（浏览器仅支持 H.264）：自动热切入 L2 按需转码模式
	relay2 := NewRemoteVideoRelay("userC", agora.VideoStreamHigh, 1200, host, sessA, limiter)
	defer relay2.Close()
	relay2.EnqueueEncoded(agora.EncodedVideoFrame{
		RemoteUID:     "userC",
		Data:          pool.CopyVideoBuffer([]byte{0x00, 0x00, 0x00, 0x01, 0x40, 0x01}),
		Codec:         agora.VideoCodecH265,
		IsKeyFrame:    true,
		Width:         640,
		Height:        360,
		CaptureTimeMs: 200,
	})
	time.Sleep(80 * time.Millisecond)
	if VideoRelayMode(relay2.mode.Load()) != VideoRelayTranscodeH264 {
		t.Fatalf("expected automatic switch to L2 H.264 transcode mode when remote sends H.265")
	}
	if limiter.ActiveCount() != 1 {
		t.Fatalf("expected 1 active transcoder allocated, got %d", limiter.ActiveCount())
	}

	// 推送解码后的 YUV420 帧验证转码管线无阻塞运行
	yuv := pool.GetVideoBuffer(640 * 360 * 3 / 2)
	yuv = yuv[:640*360*3/2]
	relay2.EnqueueRawYUV(agora.RawYUVVideoFrame{
		RemoteUID:     "userC",
		Data:          yuv,
		Width:         640,
		Height:        360,
		YStride:       640,
		UStride:       320,
		VStride:       320,
		CaptureTimeMs: 233,
	})
	recvFrames.Add(1)
	time.Sleep(50 * time.Millisecond)
}
