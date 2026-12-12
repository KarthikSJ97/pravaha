package consumer

import (
	"context"
	"log/slog"
	"sync"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	sinkconfig "github.com/KarthikSJ97/pravaha/src/sinks/github-hdfs/internal/config"
	"github.com/KarthikSJ97/pravaha/src/sinks/github-hdfs/internal/manifest"
)

// Runner hosts normalized and raw HDFS landing consumers.
type Runner struct {
	cfg sinkconfig.Config
	log *slog.Logger
	met *metrics.Registry
}

// New constructs a GitHub HDFS sink runner.
func New(cfg sinkconfig.Config, log *slog.Logger, met *metrics.Registry) *Runner {
	return &Runner{cfg: cfg, log: log, met: met}
}

// Run blocks until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	r.met.SetGauge(r.cfg.WorkerEnabledMetric, boolToGauge(r.cfg.WorkerEnabled))
	if !r.cfg.WorkerEnabled {
		r.log.Info("github hdfs sink worker disabled")
		<-ctx.Done()
		return
	}

	r.log.Info("github hdfs sink worker starting",
		"ingestion_mode", r.cfg.IngestionMode,
		"replay_run_id", r.cfg.ReplayRunID,
		"hdfs_path_prefix", r.cfg.HDFSPathPrefix,
	)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := RunStream(ctx, r.log, r.met, r.cfg, r.cfg.Normalized, manifest.LayoutNormalized, envelope.SchemaVersion); err != nil {
			r.log.Error("normalized stream exited", "error", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := RunStream(ctx, r.log, r.met, r.cfg, r.cfg.Raw, manifest.LayoutRaw, 0); err != nil {
			r.log.Error("raw stream exited", "error", err)
		}
	}()
	wg.Wait()
}

func boolToGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}