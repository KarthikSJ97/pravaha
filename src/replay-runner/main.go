package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/KarthikSJ97/pravaha/src/internal/health"
	"github.com/KarthikSJ97/pravaha/src/internal/httpserver"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkaready"
	"github.com/KarthikSJ97/pravaha/src/internal/logging"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
	runnerconfig "github.com/KarthikSJ97/pravaha/src/replay-runner/internal/config"
	"github.com/KarthikSJ97/pravaha/src/replay-runner/internal/runner"
)

func main() {
	cfg, err := runnerconfig.Load()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(1)
	}

	log := logging.New(cfg.LogLevel, cfg.LogFormat).With("service", cfg.ServiceName)
	log.Info("starting",
		"http_addr", cfg.HTTPAddr,
		"run_id", cfg.RunID,
		"dataset_manifest", cfg.DatasetManifest,
		"worker_enabled", cfg.WorkerEnabled,
	)

	healthHandler := health.NewHandler()
	kafkaready.Register(healthHandler, cfg.KafkaBrokers, cfg.RequireKafka, log)
	healthHandler.Register("replay_runner_worker_config", func(_ context.Context) error {
		return cfg.WorkerConfigOK()
	})

	m := metrics.NewWithIngestion(cfg.ServiceName, replay.ModeReplay, cfg.RunID)
	m.SetGauge(cfg.WorkerEnabledMetric, gauge(cfg.WorkerEnabled))
	if cfg.WorkerEnabled {
		m.InitCounter(cfg.MetricMessagesPublished)
		m.InitCounter(cfg.MetricPublishErrorsTotal)
	}
	srv := httpserver.New(cfg.HTTPAddr, log, healthHandler, m)

	workerCtx, stopWorker := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runner.New(cfg, log, m).Run(workerCtx)
	}()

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

	stopWorker()
	wg.Wait()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown failed", "error", err)
		os.Exit(1)
	}
	log.Info("stopped")
}

func gauge(enabled bool) float64 {
	if enabled {
		return 1
	}
	return 0
}