package agora

import (
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestMeter() (*IngressMeter, *fakeClock) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	m := NewIngressMeter(IngressEstimates{AudioBps: 40_000, VideoHighBps: 1_000_000, VideoLowBps: 250_000})
	m.now = clk.Now
	return m, clk
}

func TestIngressAudioUsesNominalPerSubscription(t *testing.T) {
	m, _ := newTestMeter()
	m.SetAudio("a", true)
	m.SetAudio("b", true)
	snap := m.Snapshot()
	if snap.AudioSubs != 2 || snap.AudioBps != 80_000 {
		t.Fatalf("audio subs=%d bps=%d, want 2 / 80000", snap.AudioSubs, snap.AudioBps)
	}
	m.SetAudio("a", false)
	if got := m.Snapshot().AudioBps; got != 40_000 {
		t.Fatalf("after unsubscribe bps=%d, want 40000", got)
	}
}

func TestIngressVideoWarmupThenMeasuredThenIdle(t *testing.T) {
	m, clk := newTestMeter()
	m.SetVideo("a", VideoSubOptions{StreamType: VideoStreamHigh, EncodedFrameOnly: true})

	// 预热期、无数据：名义估值
	if got := m.Snapshot().VideoBps; got != 1_000_000 {
		t.Fatalf("warmup bps=%d, want nominal 1000000", got)
	}

	// 1s 内收到 62500 字节 => 500 kbps
	for i := 0; i < 10; i++ {
		clk.Advance(100 * time.Millisecond)
		m.RecordVideoBytes("a", 6250)
	}
	if got := m.Snapshot().VideoBps; got < 480_000 || got > 520_000 {
		t.Fatalf("measured bps=%d, want ~500000", got)
	}

	// 超过预热窗口没有任何数据 => 0（远端暂停/静音）
	clk.Advance(ingressWarmup + time.Second)
	if got := m.Snapshot().VideoBps; got != 0 {
		t.Fatalf("idle bps=%d, want 0", got)
	}
}

func TestIngressVideoNeverReceivesDataAfterWarmupIsZero(t *testing.T) {
	m, clk := newTestMeter()
	m.SetVideo("a", VideoSubOptions{StreamType: VideoStreamLow, EncodedFrameOnly: true})
	clk.Advance(ingressWarmup + time.Second)
	snap := m.Snapshot()
	if snap.VideoBps != 0 || snap.VideoLowSubs != 1 {
		t.Fatalf("bps=%d lowSubs=%d, want 0 / 1", snap.VideoBps, snap.VideoLowSubs)
	}
}

func TestIngressYUVSubscriptionUsesNominal(t *testing.T) {
	m, clk := newTestMeter()
	m.SetVideo("a", VideoSubOptions{StreamType: VideoStreamLow, EncodedFrameOnly: false})
	clk.Advance(10 * time.Second)
	if got := m.Snapshot().VideoBps; got != 250_000 {
		t.Fatalf("yuv bps=%d, want nominal 250000", got)
	}
}

func TestAggregateIngressDuplicate(t *testing.T) {
	mk := func(uid string, bps int64) IngressSnapshot {
		return IngressSnapshot{
			VideoHighSubs: 1,
			VideoBps:      bps,
			Streams:       []IngressStream{{RemoteUID: uid, Kind: IngressKindVideoHigh, Bps: bps}},
		}
	}
	// 同频道 ch1：u1/u2/u3 都订阅了 "pub" 这一路 1 Mbps 视频 => 3 份，重复 2 份
	items := []ChannelIngress{
		{ChannelID: "ch1", Snapshot: mk("pub", 1_000_000)},
		{ChannelID: "ch1", Snapshot: mk("pub", 1_000_000)},
		{ChannelID: "ch1", Snapshot: mk("pub", 1_000_000)},
		// 不同频道同 uid 不应被合并
		{ChannelID: "ch2", Snapshot: mk("pub", 1_000_000)},
	}
	agg := AggregateIngress(items)
	if agg.TotalBps != 4_000_000 {
		t.Fatalf("total=%d, want 4000000", agg.TotalBps)
	}
	if agg.DuplicateBps != 2_000_000 {
		t.Fatalf("duplicate=%d, want 2000000", agg.DuplicateBps)
	}
	if agg.VideoHighSubs != 4 {
		t.Fatalf("videoHighSubs=%d, want 4", agg.VideoHighSubs)
	}
}
