package ingest

import (
	"context"
	"log/slog"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/checkpoint"
	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// ArchiveHandler receives a validated gzip archive for one hour.
type ArchiveHandler func(ctx context.Context, hour archivehour.Hour, gzipPayload []byte, eventLines int) error

// CheckpointOnly persists source progress after fetch/validate (slice 3).
type CheckpointOnly struct {
	cfg   githubconfig.Config
	log   *slog.Logger
	met   *metrics.Registry
	store checkpoint.Store
}

// NewCheckpointOnly constructs a handler that only advances the source checkpoint.
func NewCheckpointOnly(cfg githubconfig.Config, log *slog.Logger, met *metrics.Registry, store checkpoint.Store) *CheckpointOnly {
	return &CheckpointOnly{cfg: cfg, log: log, met: met, store: store}
}

// Handle implements ArchiveHandler.
func (h *CheckpointOnly) Handle(ctx context.Context, hour archivehour.Hour, gzipPayload []byte, eventLines int) error {
	_ = ctx
	_ = gzipPayload
	if err := h.store.Save(hour); err != nil {
		return err
	}
	h.met.SetGauge(h.cfg.MetricArchiveLastCompletedUnix, float64(hour.StartUnix()))
	h.log.Info("github archive hour accepted",
		"hour", hour.String(),
		"event_lines", eventLines,
	)
	return nil
}
