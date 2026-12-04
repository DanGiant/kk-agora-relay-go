package service

import (
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/auth"
	"github.com/kk-rtc/kk-agora-relay-go/internal/bridge"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
	"github.com/kk-rtc/kk-agora-relay-go/internal/rtc"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
)

// RTCService 借鉴 livekit-server pkg/service/rtcservice.go：
// 负责 /rtc WebSocket 接入、/rtc/validate 预检、断线重连 sid 恢复及 Worker 内部负载报告。
type RTCService struct {
	cfg              *config.WorkerConfig
	webrtcFactory    *rtc.WebRTCFactory
	agoraEngine      agora.EngineDriver
	kmsProvider      kms.Provider
	transcodeLimiter *bridge.VideoTranscodeLimiter

	draining atomic.Bool

	mu           sync.RWMutex
	bySID        map[string]*rtc.Participant
	byChannelUID map[string]*rtc.Participant
}

func NewRTCService(
	cfg *config.WorkerConfig,
	webrtcFactory *rtc.WebRTCFactory,
	agoraEngine agora.EngineDriver,
	kmsProvider kms.Provider,
) *RTCService {
	return &RTCService{
		cfg:              cfg,
		webrtcFactory:    webrtcFactory,
		agoraEngine:      agoraEngine,
		kmsProvider:      kmsProvider,
		transcodeLimiter: bridge.NewVideoTranscodeLimiter(cfg.MaxVideoTranscoders),
		bySID:            make(map[string]*rtc.Participant),
		byChannelUID:     make(map[string]*rtc.Participant),
	}
}

func (s *RTCService) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/rtc", s.ServeWebSocket)
	mux.HandleFunc("/rtc/validate", s.ServeValidate)
	mux.HandleFunc("/internal/status", s.ServeWorkerStatus)
	mux.HandleFunc("/internal/drain", s.ServeWorkerDrain)
}

func (s *RTCService) ServeValidate(w http.ResponseWriter, r *http.Request) {
	token := extractAccessToken(r)
	if _, err := auth.VerifyGatewayJWT(token, s.cfg.JWTSecret); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
}

func (s *RTCService) ServeWebSocket(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	token := extractAccessToken(r)
	claims, err := auth.VerifyGatewayJWT(token, s.cfg.JWTSecret)
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}

	isReconnect := q.Get("reconnect") == "1" || q.Get("reconnect") == "true"
	reconnectSID := q.Get("sid")

	if !isReconnect && s.draining.Load() {
		http.Error(w, "worker is draining", http.StatusServiceUnavailable)
		return
	}
	if !isReconnect && s.ActiveParticipantCount() >= s.cfg.MaxParticipants {
		http.Error(w, "worker participant capacity reached", http.StatusServiceUnavailable)
		return
	}

	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true, // 支持跨域 H5 页面直接发起 WSS 连接
	})
	if err != nil {
		return
	}

	codec := protocol.NewCodec(q.Get("protocol"))
	wsConn := NewWSSignalConn(ws, codec)

	// 0. 连接建立后首条信令必须为 join：携带声网 appId 与 rtcToken（由业务系统签发，中继不向业务系统取 Token）
	join, err := wsConn.ReadJoinRequest(r.Context(), joinReadTimeout)
	if err != nil {
		wsConn.RejectAndClose("join request required: " + err.Error())
		return
	}
	if join.AppID != s.cfg.Agora.AppID {
		wsConn.RejectAndClose("agora app id mismatch")
		return
	}
	if join.RTCToken == "" {
		wsConn.RejectAndClose(rtc.ErrMissingRTCToken.Error())
		return
	}

	// 1. 处理 30 秒保活窗口内的客户端断网重连 (reconnect=1&sid=...)
	if isReconnect && reconnectSID != "" {
		s.mu.RLock()
		existing := s.bySID[reconnectSID]
		s.mu.RUnlock()

		if existing != nil && existing.ChannelID() == claims.ChannelID && existing.UID() == claims.UID {
			if existing.Resume(wsConn) {
				// 重连时客户端可能已由业务系统重新签发 Token，直接续期（失败不影响会话恢复，由客户端重试 refresh）
				_ = existing.RenewRTCToken(join.RTCToken)
				readTimeout := s.cfg.PingTimeout + 10*time.Second
				wsConn.ReadLoop(r.Context(), readTimeout, existing.HandleSignalRequest)
				existing.OnSignalConnClosed(wsConn.ConnectionID())
				return
			}
		}
	}

	// 2. 若同一 (channelId, uid) 存在残留旧实例，先安全驱逐旧连接防止声网频道同 UID 互踢死循环
	userKey := claims.ChannelID + ":" + claims.UID
	s.mu.RLock()
	stale := s.byChannelUID[userKey]
	s.mu.RUnlock()
	if stale != nil {
		stale.Close("duplicate_login_replaced")
	}

	autoSub := q.Get("auto_subscribe") != "0" && q.Get("auto_subscribe") != "false"
	participant, err := rtc.NewParticipant(r.Context(), rtc.ParticipantParams{
		Claims:           claims,
		RTCToken:         join.RTCToken,
		AutoSubscribe:    autoSub,
		WorkerCfg:        s.cfg,
		WebRTCFactory:    s.webrtcFactory,
		AgoraEngine:      s.agoraEngine,
		KMSProvider:      s.kmsProvider,
		TranscodeLimiter: s.transcodeLimiter,
		InitialSink:      wsConn,
		OnClosed:         s.removeParticipant,
	})
	if err != nil {
		_ = wsConn.WriteResponse(&protocol.SignalResponse{Error: "init participant failed: " + err.Error()})
		wsConn.Close()
		return
	}

	s.mu.Lock()
	s.bySID[participant.SID()] = participant
	s.byChannelUID[userKey] = participant
	s.mu.Unlock()

	if err := participant.Start(); err != nil {
		participant.Close("start_failed")
		return
	}

	readTimeout := s.cfg.PingTimeout + 10*time.Second
	wsConn.ReadLoop(r.Context(), readTimeout, participant.HandleSignalRequest)
	participant.OnSignalConnClosed(wsConn.ConnectionID())
}

func (s *RTCService) ServeWorkerStatus(w http.ResponseWriter, _ *http.Request) {
	report := s.BuildStatusReport()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(report)
}

func (s *RTCService) ServeWorkerDrain(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	s.draining.Store(true)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"draining":true}`))
}

func (s *RTCService) BuildStatusReport() protocol.WorkerStatusReport {
	s.mu.RLock()
	activeParticipants := len(s.bySID)
	downlinkTracks := 0
	sids := make([]string, 0, activeParticipants)
	ingressItems := make([]agora.ChannelIngress, 0, activeParticipants)
	for sid, pt := range s.bySID {
		sids = append(sids, sid)
		downlinkTracks += pt.DownlinkTrackCount()
		ingressItems = append(ingressItems, agora.ChannelIngress{
			ChannelID: pt.ChannelID(),
			Snapshot:  pt.IngressSnapshot(),
		})
	}
	s.mu.RUnlock()

	ingress := agora.AggregateIngress(ingressItems)
	metrics.AgoraIngressBitrateBps.WithLabelValues("audio").Set(float64(ingress.AudioBps))
	metrics.AgoraIngressBitrateBps.WithLabelValues("video").Set(float64(ingress.VideoBps))
	metrics.AgoraIngressDuplicateBitrateBps.Set(float64(ingress.DuplicateBps))
	metrics.AgoraSubscriptions.WithLabelValues(agora.IngressKindAudio).Set(float64(ingress.AudioSubs))
	metrics.AgoraSubscriptions.WithLabelValues(agora.IngressKindVideoHigh).Set(float64(ingress.VideoHighSubs))
	metrics.AgoraSubscriptions.WithLabelValues(agora.IngressKindVideoLow).Set(float64(ingress.VideoLowSubs))

	rpt := protocol.WorkerStatusReport{
		WorkerID:               s.cfg.WorkerID,
		UDSPath:                s.cfg.UDSPath,
		HTTPAddr:               s.cfg.HTTPListenAddr,
		UDPPort:                s.webrtcFactory.UDPPort(),
		TCPPort:                s.cfg.WebRTC.TCPPort,
		ActiveParticipants:     activeParticipants,
		ActiveDownlinkTracks:   downlinkTracks,
		ActiveVideoTranscoders: s.transcodeLimiter.ActiveCount(),
		MaxParticipants:        s.cfg.MaxParticipants,
		Draining:               s.draining.Load(),
		UpdatedAtUnixMs:        time.Now().UnixMilli(),
		ParticipantSIDs:        sids,

		IngressBitrateBps:          ingress.TotalBps,
		IngressDuplicateBitrateBps: ingress.DuplicateBps,
		MaxIngressBitrateBps:       int64(s.cfg.MaxIngressMbps) * 1_000_000,
	}
	rpt.LoadScore = rpt.ComputeLoadScore()
	return rpt
}

func (s *RTCService) ActiveParticipantCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.bySID)
}

// Shutdown 优雅关闭所有活跃 Participant，释放 Pion 与声网连接
func (s *RTCService) Shutdown() {
	s.draining.Store(true)
	s.mu.RLock()
	list := make([]*rtc.Participant, 0, len(s.bySID))
	for _, pt := range s.bySID {
		list = append(list, pt)
	}
	s.mu.RUnlock()

	var wg sync.WaitGroup
	for _, pt := range list {
		wg.Add(1)
		go func(p *rtc.Participant) {
			defer wg.Done()
			p.Close("worker_shutdown")
		}(pt)
	}
	wg.Wait()
}

func (s *RTCService) removeParticipant(sid, channelID, uid string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.bySID, sid)
	key := channelID + ":" + uid
	if cur, ok := s.byChannelUID[key]; ok && cur.SID() == sid {
		delete(s.byChannelUID, key)
	}
}

// joinReadTimeout 连接建立后等待 join 信令的最长时间
const joinReadTimeout = 10 * time.Second

// extractAccessToken 读取网关 JWT（仅用于 gatewayJwt；声网 rtcToken 不走 URL，避免进入访问日志）
func extractAccessToken(r *http.Request) string {
	if tok := r.URL.Query().Get("access_token"); tok != "" {
		return tok
	}
	const prefix = "Bearer "
	authHeader := r.Header.Get("Authorization")
	if len(authHeader) > len(prefix) && authHeader[:len(prefix)] == prefix {
		return authHeader[len(prefix):]
	}
	return ""
}
