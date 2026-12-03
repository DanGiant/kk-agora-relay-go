package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "kk_relay"

var (
	ActiveParticipants = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "active_participants",
		Help:      "Current number of active Participant relay sessions.",
	})

	ActiveAgoraConnections = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "active_agora_connections",
		Help:      "Current number of active 1:1 Agora RtcConnections.",
	})

	ReconnectingParticipants = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "reconnecting_participants",
		Help:      "Current number of Participants in 30s grace reconnection window.",
	})

	MediaTracksTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "media_tracks_active",
		Help:      "Active media relay pipelines partitioned by direction, kind, and processing mode (l0_direct, l1_repacket, l2_transcode).",
	}, []string{"dir", "kind", "mode"})

	ICEConnectDurationMs = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Name:      "pion_ice_connect_duration_ms",
		Help:      "Time taken for Pion PCTransport ICE to reach connected state.",
		Buckets:   []float64{50, 100, 200, 400, 800, 1500, 3000, 6000},
	}, []string{"target"})

	UplinkDropWaitKeyframeTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "uplink_frame_drop_wait_keyframe_total",
		Help:      "Total uplink video frames dropped while waiting for clean keyframe after RTP sequence gap.",
	})

	PLIThrottledTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "pli_throttled_total",
		Help:      "Total downlink intra-frame requests coalesced by 1s trailing-edge throttler.",
	})

	AgoraEncryptionErrorsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "agora_encryption_errors_total",
		Help:      "P0 Alert: Total Agora channel encryption errors reported by OnEncryptionError.",
	})

	TranscodeQuotaRejectedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "transcode_quota_rejected_total",
		Help:      "Total L2 video transcode fallback requests rejected due to worker concurrency limit.",
	})

	AgoraIngressBitrateBps = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "agora_ingress_bitrate_bps",
		Help:      "Worker-wide SD-RTN -> gateway ingress bitrate (sum over all per-participant subscriptions), by kind (audio, video).",
	}, []string{"kind"})

	AgoraIngressDuplicateBitrateBps = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "agora_ingress_duplicate_bitrate_bps",
		Help:      "Extra ingress bitrate caused by the same remote stream being pulled by k>1 local connections of one channel (sum - max).",
	})

	AgoraSubscriptions = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "agora_subscriptions_active",
		Help:      "Active Agora subscriptions held by the worker, by kind (audio, video_high, video_low).",
	}, []string{"kind"})

	AgoraIngressVideoBytesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "agora_ingress_video_bytes_total",
		Help:      "Measured encoded video bytes received from Agora (EncodedFrameOnly subscriptions only).",
	})

	CgoCallbackDropsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "cgo_callback_drops_total",
		Help:      "Frames dropped at non-blocking Cgo observer channel boundary.",
	}, []string{"kind"})
)

// Handler 返回标准 Prometheus /metrics HTTP 处理器
func Handler() http.Handler {
	return promhttp.Handler()
}
