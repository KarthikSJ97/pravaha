package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/connector"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/job"
	"github.com/KarthikSJ97/pravaha/src/internal/health"
	"github.com/KarthikSJ97/pravaha/src/internal/httpserver"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkaready"
	"github.com/KarthikSJ97/pravaha/src/internal/logging"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func main() {
	cfg, err := osmconfig.Load()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(1)
	}

	log := logging.New(cfg.LogLevel, cfg.LogFormat).With("service", cfg.ServiceName)
	m := metrics.NewWithPipeline(cfg.ServiceName, metrics.SourceOSM, "live", "")

	if cfg.SnapshotJobMode != "" {
		log.Info("running one-shot job", "mode", cfg.SnapshotJobMode)
		if err := job.Run(context.Background(), cfg, log, m); err != nil {
			log.Error("job failed", "error", err)
			os.Exit(1)
		}
		log.Info("job completed", "mode", cfg.SnapshotJobMode)
		return
	}

	log.Info("starting",
		"http_addr", cfg.HTTPAddr,
		"raw_topic", cfg.RawTopic,
		"worker_enabled", cfg.WorkerEnabled,
	)

	healthHandler := health.NewHandler()
	kafkaready.Register(healthHandler, cfg.KafkaBrokers, cfg.RequireKafka, log)
	healthHandler.Register("osm_worker_config", func(_ context.Context) error {
		return cfg.WorkerConfigOK()
	})

	m.SetGauge(cfg.WorkerEnabledMetric, gauge(cfg.WorkerEnabled))
	srv := httpserver.New(cfg.HTTPAddr, log, healthHandler, m)

	workerCtx, stopWorker := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		connector.New(cfg, log, m).Run(workerCtx)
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