package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/KarthikSJ97/pravaha/src/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/health"
	"github.com/KarthikSJ97/pravaha/src/internal/httpserver"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkaready"
	"github.com/KarthikSJ97/pravaha/src/internal/logging"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(1)
	}

	log := logging.New(cfg.LogLevel, cfg.LogFormat).With("service", cfg.ServiceName)
	log.Info("starting", "http_addr", cfg.HTTPAddr)

	healthHandler := health.NewHandler()
	kafkaready.Register(healthHandler, cfg.KafkaBrokers, cfg.RequireKafka, log)

	m := metrics.New(cfg.ServiceName)
	srv := httpserver.New(cfg.HTTPAddr, log, healthHandler, m)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		log.Info("signal received", "signal", sig.String())
	case err := <-errCh:
		if err != nil {
			log.Error("server failed", "error", err)
			os.Exit(1)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Error("shutdown failed", "error", err)
		os.Exit(1)
	}
	log.Info("stopped")
}