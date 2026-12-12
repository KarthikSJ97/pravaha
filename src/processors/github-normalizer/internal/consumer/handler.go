package consumer

import (
	"context"
	"log/slog"

	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	githubnorm "github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/config"
	"github.com/segmentio/kafka-go"
)

// Handler consumes raw GitHub events (slice 5: metrics only; parse in slice 6).
type Handler struct {
	cfg githubnorm.Config
	log *slog.Logger
	met *metrics.Registry
}

// NewHandler constructs a raw message handler.
func NewHandler(cfg githubnorm.Config, log *slog.Logger, met *metrics.Registry) *Handler {
	return &Handler{cfg: cfg, log: log, met: met}
}

// Process handles one raw Kafka message.
func (h *Handler) Process(ctx context.Context, msg kafka.Message) error {
	_ = ctx
	h.met.IncCounter(h.cfg.MetricRawMessagesTotal)
	h.log.Debug("github raw message consumed",
		"topic", msg.Topic,
		"partition", msg.Partition,
		"offset", msg.Offset,
		"bytes", len(msg.Value),
	)
	return nil
}
