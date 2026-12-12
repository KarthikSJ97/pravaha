package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	workerconfig "github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/config"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/cworker"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/lifecycwf"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/reconcilwf"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/replaywf"
	"github.com/KarthikSJ97/pravaha/src/cadence-worker/internal/sparkwf"
	"github.com/KarthikSJ97/pravaha/src/internal/cadence"
	"github.com/KarthikSJ97/pravaha/src/internal/health"
	"github.com/KarthikSJ97/pravaha/src/internal/httpserver"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkaready"
	"github.com/KarthikSJ97/pravaha/src/internal/logging"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	cadenceworker "go.uber.org/cadence/worker"
)

func main() {
	cfg, err := workerconfig.Load()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(1)
	}

	log := logging.New(cfg.LogLevel, cfg.LogFormat).With("service", cfg.ServiceName)
	log.Info("starting",
		"http_addr", cfg.HTTPAddr,
		"cadence_host", cfg.Host,
		"cadence_port", cfg.Port,
		"domain", cfg.Domain,
		"task_list", cfg.TaskList,
		"worker_enabled", cfg.WorkerEnabled,
	)

	healthHandler := health.NewHandler()
	if cfg.RequireKafka {
		kafkaready.Register(healthHandler, cfg.KafkaBrokers, cfg.RequireKafka, log)
	}
	healthHandler.Register("cadence_worker_config", func(_ context.Context) error {
		return cfg.WorkerConfigOK()
	})

	m := metrics.New(cfg.ServiceName)
	m.SetGauge(cfg.WorkerEnabledMetric, gauge(cfg.WorkerEnabled))

	var conn *cadence.Conn
	var w cadenceworker.Worker
	if cfg.WorkerEnabled {
		conn, err = cadence.Dial(cfg.DialConfig())
		if err != nil {
			log.Error("cadence dial failed", "error", err)
			os.Exit(1)
		}
		healthHandler.Register("cadence_domain", func(ctx context.Context) error {
			return conn.DescribeDomain(ctx)
		})
		replayActs := &replaywf.Activities{
			Brokers:           cfg.KafkaBrokers,
			TopicPartitions:   cfg.ReplayTopicPartitions,
			ReplicationFactor: cfg.ReplayReplicationFactor,
			KafkaClientID:     cfg.ReplayKafkaClientID,
			KafkaRequiredAcks: cfg.ReplayKafkaRequiredAcks,
		}
		sparkActs := &sparkwf.Activities{
			SubmitURL: cfg.SparkSubmitURL,
			HDFSRoot:  cfg.SparkHDFSRoot,
		}
		reconcileActs := &reconcilwf.Activities{HDFSRoot: cfg.SparkHDFSRoot}
		lifecycleActs := &lifecycwf.Activities{SubmitURL: cfg.SparkSubmitURL, HDFSRoot: cfg.SparkHDFSRoot}
		w, err = cworker.New(conn.Service, cfg.Domain, cfg.TaskList, cworker.Options(cfg.MaxConcurrentActivities), replayActs, sparkActs, reconcileActs, lifecycleActs)
		if err != nil {
			_ = conn.Close()
			log.Error("cadence worker create failed", "error", err)
			os.Exit(1)
		}
		if err := w.Start(); err != nil {
			_ = conn.Close()
			log.Error("cadence worker start failed", "error", err)
			os.Exit(1)
		}
		log.Info("cadence worker polling", "task_list", cfg.TaskList, "domain", cfg.Domain)
	}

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
			stopWorker(w, conn)
			os.Exit(1)
		}
	}

	stopWorker(w, conn)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown failed", "error", err)
		os.Exit(1)
	}
	log.Info("stopped")
}

func stopWorker(w cadenceworker.Worker, conn *cadence.Conn) {
	if w != nil {
		w.Stop()
	}
	if conn != nil {
		_ = conn.Close()
	}
}

func gauge(enabled bool) float64 {
	if enabled {
		return 1
	}
	return 0
}
