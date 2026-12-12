package connector

import (
	"context"
	"log/slog"

	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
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
	r.log.Info("github worker enabled; archive ingestion not implemented (slice 3+)",
		"archive_base_url", r.cfg.ArchiveBaseURL,
		"raw_topic", r.cfg.RawTopic,
		"checkpoint_path", r.cfg.CheckpointPath,
	)
	<-ctx.Done()
}

func boolToGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}