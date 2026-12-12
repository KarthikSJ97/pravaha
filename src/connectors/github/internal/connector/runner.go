package connector

import (
	"context"
	"log/slog"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archive"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/checkpoint"
	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/ingest"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/rawpublish"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// Runner hosts the GitHub archive ingestion worker (slice 3+).
type Runner struct {
	cfg githubconfig.Config
	log *slog.Logger
	met *metrics.Registry
}

// New constructs a connector runner.
func New(cfg githubconfig.Config, log *slog.Logger, met *metrics.Registry) *Runner {
	return &Runner{cfg: cfg, log: log, met: met}
}

// Run blocks until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	r.met.SetGauge(r.cfg.WorkerEnabledMetric, boolToGauge(r.cfg.WorkerEnabled))
	if !r.cfg.WorkerEnabled {
		r.log.Info("github worker disabled; archive fetch not started")
		<-ctx.Done()
		return
	}
	store, err := checkpoint.OpenFile(r.cfg.CheckpointPath)
	if err != nil {
		r.log.Error("checkpoint store failed", "error", err)
		<-ctx.Done()
		return
	}
	acks, err := githubconfig.ParseKafkaRequiredAcks(r.cfg.KafkaRequiredAcks)
	if err != nil {
		r.log.Error("kafka acks config invalid", "error", err)
		<-ctx.Done()
		return
	}
	producer, err := rawpublish.NewKafkaProducer(r.cfg, acks)
	if err != nil {
		r.log.Error("kafka producer failed", "error", err)
		<-ctx.Done()
		return
	}
	defer func() {
		if err := producer.Close(); err != nil {
			r.log.Error("kafka producer close failed", "error", err)
		}
	}()

	var handler ingest.ArchiveHandler
	handler = rawpublish.NewPublisher(r.cfg, r.log, r.met, producer, store).Handle

	worker := archive.NewWorker(r.cfg, r.log, r.met, handler, store)
	r.log.Info("github archive worker started",
		"poll_interval", r.cfg.PollInterval.String(),
		"archive_base_url", r.cfg.ArchiveBaseURL,
		"raw_topic", r.cfg.RawTopic,
		"checkpoint_path", r.cfg.CheckpointPath,
		"max_batch", r.cfg.ArchiveMaxBatch,
	)

	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()

	runTick := func() {
		if err := worker.Tick(ctx); err != nil {
			r.log.Error("archive tick failed", "error", err)
		}
	}
	runTick()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runTick()
		}
	}
}

func boolToGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}
