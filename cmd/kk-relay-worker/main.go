package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/kms"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
	"github.com/kk-rtc/kk-agora-relay-go/internal/rtc"
	"github.com/kk-rtc/kk-agora-relay-go/internal/service"
)

func main() {
	cfgPath := flag.String("config", "", "path to worker yaml config")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.LoadWorkerConfig(*cfgPath)
	if err != nil {
		slog.Error("failed to load worker config", "err", err)
		os.Exit(1)
	}

	// 1. 初始化进程级声网全局单例
	agoraEngine := agora.NewDefaultEngine()
	if err := agoraEngine.Init(cfg.Agora); err != nil {
		slog.Error("failed to initialize agora engine", "err", err)
		os.Exit(1)
	}

	// 2. 初始化单端口复用 Pion WebRTC 工厂 (ICE UDPMux + TCPMux)
	webrtcFactory, err := rtc.NewWebRTCFactory(cfg.WebRTC)
	if err != nil {
		slog.Error("failed to initialize webrtc factory", "err", err)
		agoraEngine.Shutdown()
		os.Exit(1)
	}

	// 3. 初始化 KMS 客户端与 RTCService
	kmsProvider, err := kms.NewProvider(cfg.KMS)
	if err != nil {
		slog.Error("failed to initialize kms provider", "err", err)
		webrtcFactory.Close()
		agoraEngine.Shutdown()
		os.Exit(1)
	}

	rtcSvc := service.NewRTCService(cfg, webrtcFactory, agoraEngine, kmsProvider)
	mux := http.NewServeMux()
	rtcSvc.RegisterRoutes(mux)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	var udsServer *http.Server
	if cfg.UDSPath != "" {
		_ = os.MkdirAll(filepath.Dir(cfg.UDSPath), 0o755)
		_ = os.Remove(cfg.UDSPath)
		udsLn, err := net.Listen("unix", cfg.UDSPath)
		if err != nil {
			slog.Error("failed to listen unix domain socket", "path", cfg.UDSPath, "err", err)
			os.Exit(1)
		}
		udsServer = &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			slog.Info("kk-relay-worker listening on UDS", "worker_id", cfg.WorkerID, "uds", cfg.UDSPath)
			if err := udsServer.Serve(udsLn); err != nil && err != http.ErrServerClosed {
				slog.Error("worker uds server error", "err", err)
			}
		}()
	}

	var tcpServer *http.Server
	if cfg.HTTPListenAddr != "" {
		tcpServer = &http.Server{
			Addr:              cfg.HTTPListenAddr,
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			slog.Info("kk-relay-worker listening on HTTP",
				"worker_id", cfg.WorkerID,
				"addr", cfg.HTTPListenAddr,
				"ice_udp_port", webrtcFactory.UDPPort(),
			)
			if err := tcpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("worker http server error", "err", err)
			}
		}()
	}

	var metricsSrv *http.Server
	if cfg.MetricsAddr != "" {
		mMux := http.NewServeMux()
		mMux.Handle("/metrics", metrics.Handler())
		metricsSrv = &http.Server{
			Addr:              cfg.MetricsAddr,
			Handler:           mMux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			slog.Info("worker metrics server listening", "addr", cfg.MetricsAddr)
			_ = metricsSrv.ListenAndServe()
		}()
	}

	// 4. 启动向本机 Dispatcher 汇报实时负载与会话锚定列表的协程
	reportStopCh := make(chan struct{})
	if cfg.DispatcherReportURL != "" {
		go reportLoop(cfg.DispatcherReportURL, rtcSvc, reportStopCh)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	slog.Info("gracefully shutting down kk-relay-worker", "worker_id", cfg.WorkerID, "signal", sig.String())

	close(reportStopCh)

	// 严格遵循优雅停机顺序：
	// (1) 关闭所有活跃 Participant (Pion PCTransport + Agora RtcConnection.Disconnect & Release)
	rtcSvc.Shutdown()

	// (2) 停止信令监听与 Pion 套接字
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if tcpServer != nil {
		_ = tcpServer.Shutdown(ctx)
	}
	if udsServer != nil {
		_ = udsServer.Shutdown(ctx)
	}
	if cfg.UDSPath != "" {
		_ = os.Remove(cfg.UDSPath)
	}
	if metricsSrv != nil {
		_ = metricsSrv.Shutdown(ctx)
	}
	webrtcFactory.Close()

	// (3) 等待 IdleMode 回收窗口后释放声网全局单例
	agoraEngine.Shutdown()
	slog.Info("kk-relay-worker exited cleanly", "worker_id", cfg.WorkerID)
}

func reportLoop(reportURL string, rtcSvc *service.RTCService, stopCh <-chan struct{}) {
	client := &http.Client{Timeout: 2 * time.Second}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	sendOnce := func() {
		rpt := rtcSvc.BuildStatusReport()
		body, err := json.Marshal(rpt)
		if err != nil {
			return
		}
		resp, err := client.Post(reportURL, "application/json", bytes.NewReader(body))
		if err == nil {
			_ = resp.Body.Close()
		}
	}

	sendOnce()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			sendOnce()
		}
	}
}
