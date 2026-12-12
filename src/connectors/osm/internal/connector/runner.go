package connector

import (
	"context"
	"log/slog"
	"time"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/replication"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// Runner hosts the replication worker (fetch only in slice 3; Kafka in slice 4).
type Runner struct {
	cfg osmconfig.Config
	log *slog.Logger
	met *metrics.Registry
}

func New(cfg osmconfig.Config, log *slog.Logger, met *metrics.Registry) *Runner {
	return &Runner{cfg: cfg, log: log, met: met}
}

// Run blocks until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	r.met.SetGauge(r.cfg.WorkerEnabledMetric, boolToGauge(r.cfg.WorkerEnabled))
	if !r.cfg.WorkerEnabled {
		r.log.Info("osm worker disabled; replication fetch not started")
		<-ctx.Done()
		return
	}

	worker := replication.NewWorker(r.cfg, r.log, r.met, nil)
	r.log.Info("osm replication worker started",
		"poll_interval", r.cfg.PollInterval.String(),
		"base_url", r.cfg.ReplicationBaseURL,
		"raw_topic", r.cfg.RawTopic,
		"max_batch", r.cfg.ReplicationMaxBatch,
	)

	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()

	runTick := func() {
		if err := worker.Tick(ctx); err != nil {
			r.log.Error("replication tick failed", "error", err)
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