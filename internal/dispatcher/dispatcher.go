package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/auth"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
)

var ErrNoAvailableWorker = errors.New("no healthy worker available")

type workerNode struct {
	report    protocol.WorkerStatusReport
	proxy     *httputil.ReverseProxy
	updatedAt time.Time
}

type sidAnchor struct {
	workerID  string
	expiresAt time.Time
}

// Dispatcher 纯 Go 接入调度网关：负责 JWT 前置验签、多维负载权重选路、30s 重连 sid 路由锚定与 UDS WebSocket 透明反代
type Dispatcher struct {
	cfg *config.DispatcherConfig

	mu      sync.RWMutex
	workers map[string]*workerNode
	anchors map[string]sidAnchor
	stopCh  chan struct{}
}

func NewDispatcher(cfg *config.DispatcherConfig) *Dispatcher {
	d := &Dispatcher{
		cfg:     cfg,
		workers: make(map[string]*workerNode),
		anchors: make(map[string]sidAnchor),
		stopCh:  make(chan struct{}),
	}

	for _, sw := range cfg.StaticWorkers {
		rpt := protocol.WorkerStatusReport{
			WorkerID:        sw.WorkerID,
			UDSPath:         sw.UDSPath,
			HTTPAddr:        sw.HTTPAddr,
			MaxParticipants: 35,
		}
		d.upsertWorker(rpt)
	}

	go d.housekeepingLoop()
	return d
}

func (d *Dispatcher) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/rtc", d.ServeRTCProxy)
	mux.HandleFunc("/rtc/validate", d.ServeValidate)
	mux.HandleFunc("/internal/worker/report", d.ServeWorkerReport)
	mux.HandleFunc("/internal/cluster/workers", d.ServeClusterWorkers)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})
}

func (d *Dispatcher) ServeValidate(w http.ResponseWriter, r *http.Request) {
	tok := extractToken(r)
	if _, err := auth.VerifyGatewayJWT(tok, d.cfg.JWTSecret); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK"))
}

// ServeRTCProxy 验证客户端票据后，按重连 sid 锚定或最低多维负载分将 WebSocket 无缝反代至目标 Worker 进程
func (d *Dispatcher) ServeRTCProxy(w http.ResponseWriter, r *http.Request) {
	tok := extractToken(r)
	if _, err := auth.VerifyGatewayJWT(tok, d.cfg.JWTSecret); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}

	q := r.URL.Query()
	isReconnect := q.Get("reconnect") == "1" || q.Get("reconnect") == "true"
	sid := q.Get("sid")

	node, err := d.selectWorker(isReconnect, sid)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	node.proxy.ServeHTTP(w, r)
}

func (d *Dispatcher) ServeWorkerReport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var report protocol.WorkerStatusReport
	if err := json.NewDecoder(r.Body).Decode(&report); err != nil || report.WorkerID == "" {
		http.Error(w, "invalid worker report", http.StatusBadRequest)
		return
	}
	d.upsertWorker(report)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func (d *Dispatcher) ServeClusterWorkers(w http.ResponseWriter, _ *http.Request) {
	d.mu.RLock()
	list := make([]protocol.WorkerStatusReport, 0, len(d.workers))
	for _, n := range d.workers {
		list = append(list, n.report)
	}
	d.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(list)
}

func (d *Dispatcher) Close() {
	select {
	case <-d.stopCh:
	default:
		close(d.stopCh)
	}
}

func (d *Dispatcher) upsertWorker(rpt protocol.WorkerStatusReport) {
	now := time.Now()
	anchorTTL := d.cfg.SessionAnchorTTL
	if anchorTTL <= 0 {
		anchorTTL = 45 * time.Second
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	node, ok := d.workers[rpt.WorkerID]
	if !ok || node.report.UDSPath != rpt.UDSPath || node.report.HTTPAddr != rpt.HTTPAddr {
		proxy := buildWorkerReverseProxy(rpt.UDSPath, rpt.HTTPAddr)
		node = &workerNode{proxy: proxy}
		d.workers[rpt.WorkerID] = node
	}
	if rpt.LoadScore == 0 {
		rpt.LoadScore = rpt.ComputeLoadScore()
	}
	node.report = rpt
	node.updatedAt = now

	// 刷新该 Worker 托管的所有活跃 Participant SID 路由锚定表
	exp := now.Add(anchorTTL)
	for _, sid := range rpt.ParticipantSIDs {
		d.anchors[sid] = sidAnchor{
			workerID:  rpt.WorkerID,
			expiresAt: exp,
		}
	}
}

func (d *Dispatcher) selectWorker(isReconnect bool, sid string) (*workerNode, error) {
	now := time.Now()
	timeout := d.cfg.WorkerTimeout
	if timeout <= 0 {
		timeout = 8 * time.Second
	}

	d.mu.RLock()
	defer d.mu.RUnlock()

	// 1. 闪断重连优先路由至原驻留 Worker 进程（即使该 Worker 已处于 Draining 态也允许既有会话恢复）
	if isReconnect && sid != "" {
		if anchor, ok := d.anchors[sid]; ok && now.Before(anchor.expiresAt) {
			if target, exists := d.workers[anchor.workerID]; exists && d.isAliveLocked(target, now, timeout) {
				return target, nil
			}
		}
	}

	// 2. 新会话选取健康、未摘流、未满载且多维负载评分最低的 Worker
	var best *workerNode
	bestScore := math.MaxFloat64
	for _, n := range d.workers {
		if !d.isAliveLocked(n, now, timeout) || n.report.Draining {
			continue
		}
		if n.report.MaxParticipants > 0 && n.report.ActiveParticipants >= n.report.MaxParticipants {
			continue
		}
		if n.report.IngressFull() {
			continue
		}
		if n.report.LoadScore < bestScore {
			bestScore = n.report.LoadScore
			best = n
		}
	}
	if best == nil {
		return nil, ErrNoAvailableWorker
	}
	return best, nil
}

// isAliveLocked 按最近一次 Worker 状态上报判定存活。
// 静态 Worker 不再一律视为存活：进程被杀后若停止 /internal/worker/report，
// 超过 WorkerTimeout 即不可被选路，避免新会话打到死节点。
func (d *Dispatcher) isAliveLocked(n *workerNode, now time.Time, timeout time.Duration) bool {
	return now.Sub(n.updatedAt) <= timeout
}

func (d *Dispatcher) housekeepingLoop() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-d.stopCh:
			return
		case now := <-ticker.C:
			d.mu.Lock()
			for sid, anc := range d.anchors {
				if now.After(anc.expiresAt) {
					delete(d.anchors, sid)
				}
			}
			d.mu.Unlock()
		}
	}
}

func buildWorkerReverseProxy(udsPath, httpAddr string) *httputil.ReverseProxy {
	targetURL := &url.URL{Scheme: "http", Host: "worker.local"}
	if udsPath == "" && httpAddr != "" {
		targetURL = &url.URL{Scheme: "http", Host: httpAddr}
	}

	proxy := httputil.NewSingleHostReverseProxy(targetURL)
	if udsPath != "" {
		dialer := &net.Dialer{Timeout: 3 * time.Second}
		proxy.Transport = &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, "unix", udsPath)
			},
			MaxIdleConnsPerHost: 64,
		}
	}
	return proxy
}

func extractToken(r *http.Request) string {
	if tok := r.URL.Query().Get("access_token"); tok != "" {
		return tok
	}
	const prefix = "Bearer "
	h := r.Header.Get("Authorization")
	if len(h) > len(prefix) && h[:len(prefix)] == prefix {
		return h[len(prefix):]
	}
	return ""
}
