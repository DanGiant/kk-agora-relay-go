package agora

import (
	"sync"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
)

// 入口带宽（SD-RTN -> 网关）计量。
//
// 本网关每个 Participant 独占一条 RtcConnection，同一路远端流被 k 个本地订阅方各拉取一次，
// 因此入口带宽 = Σ(每个订阅的码率)。该模块按“订阅”维度累加码率，用于监控、负载评分与容量保护。
//
// 码率口径：
//   - 视频（EncodedFrameOnly=true，L1 直通）：按 OnEncodedVideoFrame 回调的实测字节做 EWMA；
//     订阅后 3s 预热期内、或尚未采到样本时使用名义估值；超过 3s 没有任何数据视为 0（远端静音/暂停）。
//   - 视频（EncodedFrameOnly=false，L2 YUV 转码）：SDK 已解码，字节不可得，使用名义估值。
//   - 音频：SDK 在内部解码后才回调 PCM，字节不可得，每个订阅按名义估值计。

const (
	IngressKindAudio     = "audio"
	IngressKindVideoHigh = "video_high"
	IngressKindVideoLow  = "video_low"
)

const (
	ingressWarmup    = 3 * time.Second
	ingressMinSample = 500 * time.Millisecond
	ingressEWMAAlpha = 0.5
)

// IngressEstimates 无法实测时使用的名义码率（bit/s）
type IngressEstimates struct {
	AudioBps     int64
	VideoHighBps int64
	VideoLowBps  int64
}

func DefaultIngressEstimates() IngressEstimates {
	return IngressEstimates{
		AudioBps:     40_000,
		VideoHighBps: 1_000_000,
		VideoLowBps:  250_000,
	}
}

func (e IngressEstimates) normalized() IngressEstimates {
	d := DefaultIngressEstimates()
	if e.AudioBps <= 0 {
		e.AudioBps = d.AudioBps
	}
	if e.VideoHighBps <= 0 {
		e.VideoHighBps = d.VideoHighBps
	}
	if e.VideoLowBps <= 0 {
		e.VideoLowBps = d.VideoLowBps
	}
	return e
}

// IngressStream 单个订阅（某个远端的某一种流）当前的入口码率
type IngressStream struct {
	RemoteUID string
	Kind      string
	Bps       int64
}

// IngressSnapshot 单个 Session 的入口订阅快照
type IngressSnapshot struct {
	AudioSubs     int
	VideoHighSubs int
	VideoLowSubs  int
	AudioBps      int64
	VideoBps      int64
	Streams       []IngressStream
}

func (s IngressSnapshot) TotalBps() int64 { return s.AudioBps + s.VideoBps }

type videoIngress struct {
	streamType  VideoStreamType
	encodedOnly bool
	since       time.Time

	bytes      uint64
	lastBytes  uint64
	lastSample time.Time
	lastDataAt time.Time
	ewmaBps    float64
	sampled    bool
}

// IngressMeter 单个 Session 的入口订阅与码率计量器（并发安全）
type IngressMeter struct {
	mu    sync.Mutex
	now   func() time.Time
	est   IngressEstimates
	audio map[string]struct{}
	video map[string]*videoIngress
}

func NewIngressMeter(est IngressEstimates) *IngressMeter {
	return &IngressMeter{
		now:   time.Now,
		est:   est.normalized(),
		audio: make(map[string]struct{}),
		video: make(map[string]*videoIngress),
	}
}

func (m *IngressMeter) SetEstimates(est IngressEstimates) {
	m.mu.Lock()
	m.est = est.normalized()
	m.mu.Unlock()
}

func (m *IngressMeter) SetAudio(remoteUID string, subscribed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if subscribed {
		m.audio[remoteUID] = struct{}{}
	} else {
		delete(m.audio, remoteUID)
	}
}

func (m *IngressMeter) SetVideo(remoteUID string, opts VideoSubOptions) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.video[remoteUID] = &videoIngress{
		streamType:  opts.StreamType,
		encodedOnly: opts.EncodedFrameOnly,
		since:       now,
		lastSample:  now,
	}
}

func (m *IngressMeter) RemoveVideo(remoteUID string) {
	m.mu.Lock()
	delete(m.video, remoteUID)
	m.mu.Unlock()
}

// RecordVideoBytes 在 OnEncodedVideoFrame 热路径上累计实测字节数
func (m *IngressMeter) RecordVideoBytes(remoteUID string, n int) {
	if n <= 0 {
		return
	}
	metrics.AgoraIngressVideoBytesTotal.Add(float64(n))
	m.mu.Lock()
	if v, ok := m.video[remoteUID]; ok {
		v.bytes += uint64(n)
		v.lastDataAt = m.now()
	}
	m.mu.Unlock()
}

// Reset 清空全部订阅（Session 关闭时调用）
func (m *IngressMeter) Reset() {
	m.mu.Lock()
	clear(m.audio)
	clear(m.video)
	m.mu.Unlock()
}

func (m *IngressMeter) Snapshot() IngressSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()

	snap := IngressSnapshot{Streams: make([]IngressStream, 0, len(m.audio)+len(m.video))}

	for uid := range m.audio {
		snap.AudioSubs++
		snap.AudioBps += m.est.AudioBps
		snap.Streams = append(snap.Streams, IngressStream{RemoteUID: uid, Kind: IngressKindAudio, Bps: m.est.AudioBps})
	}

	for uid, v := range m.video {
		m.sampleLocked(v, now)
		bps := m.videoBpsLocked(v, now)
		kind := IngressKindVideoHigh
		if v.streamType == VideoStreamLow {
			kind = IngressKindVideoLow
			snap.VideoLowSubs++
		} else {
			snap.VideoHighSubs++
		}
		snap.VideoBps += bps
		snap.Streams = append(snap.Streams, IngressStream{RemoteUID: uid, Kind: kind, Bps: bps})
	}
	return snap
}

func (m *IngressMeter) sampleLocked(v *videoIngress, now time.Time) {
	elapsed := now.Sub(v.lastSample)
	if elapsed < ingressMinSample {
		return
	}
	rate := float64(v.bytes-v.lastBytes) * 8 / elapsed.Seconds()
	if !v.sampled {
		v.ewmaBps = rate
		v.sampled = true
	} else {
		v.ewmaBps = ingressEWMAAlpha*rate + (1-ingressEWMAAlpha)*v.ewmaBps
	}
	v.lastBytes = v.bytes
	v.lastSample = now
}

func (m *IngressMeter) nominalLocked(v *videoIngress) int64 {
	if v.streamType == VideoStreamLow {
		return m.est.VideoLowBps
	}
	return m.est.VideoHighBps
}

func (m *IngressMeter) videoBpsLocked(v *videoIngress, now time.Time) int64 {
	if !v.encodedOnly {
		return m.nominalLocked(v) // L2 YUV：SDK 已解码，字节不可得
	}
	if v.lastDataAt.IsZero() {
		if now.Sub(v.since) < ingressWarmup {
			return m.nominalLocked(v) // 订阅预热期
		}
		return 0 // 订阅后长时间无数据：远端未推流/静音
	}
	if now.Sub(v.lastDataAt) > ingressWarmup {
		return 0
	}
	if !v.sampled {
		return m.nominalLocked(v)
	}
	return int64(v.ewmaBps)
}

// IngressAggregate 一个 Worker 范围内的入口带宽汇总
type IngressAggregate struct {
	TotalBps     int64 // Σ 所有订阅码率 = SD-RTN -> 本 Worker 的入口带宽
	AudioBps     int64
	VideoBps     int64
	DuplicateBps int64 // 同频道同一路流被 k>1 个本地连接重复拉取所多出的部分 = Σ(sum-max)

	AudioSubs     int
	VideoHighSubs int
	VideoLowSubs  int
}

// ChannelIngress 带频道归属的 Session 快照
type ChannelIngress struct {
	ChannelID string
	Snapshot  IngressSnapshot
}

// AggregateIngress 汇总全部 Session 的入口快照，并计算“重复拉取”所产生的额外带宽。
// 若多个本地连接共享一次拉取（理想 SFU 模型），入口只需 max 一份；本网关为 sum，二者之差即 DuplicateBps。
func AggregateIngress(items []ChannelIngress) IngressAggregate {
	type key struct {
		channel, uid, kind string
	}
	type acc struct {
		sum, max int64
	}
	streams := make(map[key]*acc)

	var agg IngressAggregate
	for _, it := range items {
		s := it.Snapshot
		agg.AudioBps += s.AudioBps
		agg.VideoBps += s.VideoBps
		agg.AudioSubs += s.AudioSubs
		agg.VideoHighSubs += s.VideoHighSubs
		agg.VideoLowSubs += s.VideoLowSubs
		for _, st := range s.Streams {
			k := key{it.ChannelID, st.RemoteUID, st.Kind}
			a := streams[k]
			if a == nil {
				a = &acc{}
				streams[k] = a
			}
			a.sum += st.Bps
			if st.Bps > a.max {
				a.max = st.Bps
			}
		}
	}
	agg.TotalBps = agg.AudioBps + agg.VideoBps
	for _, a := range streams {
		agg.DuplicateBps += a.sum - a.max
	}
	return agg
}
