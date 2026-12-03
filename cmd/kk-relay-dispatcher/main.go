package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kk-rtc/kk-agora-relay-go/internal/config"
	"github.com/kk-rtc/kk-agora-relay-go/internal/dispatcher"
	"github.com/kk-rtc/kk-agora-relay-go/internal/metrics"
)

func main() {
	cfgPath := flag.String("config", "", "path to dispatcher yaml config")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.LoadDispatcherConfig(*cfgPath)
	if err != nil {
		slog.Error("failed to load dispatcher config", "err", err)
		os.Exit(1)
	}

	disp := dispatcher.NewDispatcher(cfg)
	defer disp.Close()

	mux := http.NewServeMux()
	disp.RegisterRoutes(mux)

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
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
			slog.Info("dispatcher metrics server listening", "addr", cfg.MetricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("dispatcher metrics server error", "err", err)
			}
		}()
	}

	go func() {
		slog.Info("kk-relay-dispatcher listening", "addr", cfg.ListenAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("dispatcher server fatal error", "err", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	slog.Info("shutting down kk-relay-dispatcher", "signal", sig.String())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	if metricsSrv != nil {
		_ = metricsSrv.Shutdown(ctx)
	}
}
