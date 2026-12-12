package consumer

import (
	"context"
	"log/slog"

	normconfig "github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/segmentio/kafka-go"
)

// Runner hosts the raw-topic consumer (parse/publish in Phase 2 slice 2+).
type Runner struct {
	cfg normconfig.Config
	log *slog.Logger
	met *metrics.Registry
}

func New(cfg normconfig.Config, log *slog.Logger, met *metrics.Registry) *Runner {
	return &Runner{cfg: cfg, log: log, met: met}
}

// Run blocks until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	r.met.SetGauge(r.cfg.WorkerEnabledMetric, boolToGauge(r.cfg.WorkerEnabled))
	if !r.cfg.WorkerEnabled {
		r.log.Info("osm normalizer worker disabled; raw consume loop not started")
		<-ctx.Done()
		return
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     r.cfg.KafkaBrokers,
		GroupID:     r.cfg.ConsumerGroup,
		Topic:       r.cfg.RawInputTopic,
		MinBytes:    1,
		MaxBytes:    10 << 20,
		StartOffset: kafka.FirstOffset,
	})
	defer func() {
		if err := reader.Close(); err != nil {
			r.log.Error("kafka reader close failed", "error", err)
		}
	}()

	r.log.Info("osm normalizer consumer started",
		"raw_topic", r.cfg.RawInputTopic,
		"normalized_topic", r.cfg.NormalizedOutTopic,
		"group", r.cfg.ConsumerGroup,
	)

	for {
		if ctx.Err() != nil {
			return
		}
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.log.Error("fetch message failed", "error", err)
			continue
		}
		r.onRawMessage(msg)
		if err := reader.CommitMessages(ctx, msg); err != nil {
			r.log.Error("commit failed", "error", err, "partition", msg.Partition, "offset", msg.Offset)
		}
	}
}

func (r *Runner) onRawMessage(msg kafka.Message) {
	r.met.IncCounter(r.cfg.MetricRawMessagesTotal)
	r.log.Debug("raw replication unit received",
		"topic", msg.Topic,
		"partition", msg.Partition,
		"offset", msg.Offset,
		"bytes", len(msg.Value),
	)
}

func boolToGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}