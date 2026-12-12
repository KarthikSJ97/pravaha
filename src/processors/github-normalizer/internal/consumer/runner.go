package consumer

import (
	"context"
	"log/slog"

	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	githubnorm "github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/config"
	"github.com/segmentio/kafka-go"
)

// Runner hosts the raw-topic consumer (normalized publish slice 6+).
type Runner struct {
	cfg githubnorm.Config
	log *slog.Logger
	met *metrics.Registry
}

// New constructs a consumer runner.
func New(cfg githubnorm.Config, log *slog.Logger, met *metrics.Registry) *Runner {
	return &Runner{cfg: cfg, log: log, met: met}
}

// Run blocks until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	r.met.SetGauge(r.cfg.WorkerEnabledMetric, boolToGauge(r.cfg.WorkerEnabled))
	if !r.cfg.WorkerEnabled {
		r.log.Info("github normalizer worker disabled; raw consume loop not started")
		<-ctx.Done()
		return
	}

	handler := NewHandler(r.cfg, r.log, r.met)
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

	r.log.Info("github normalizer consumer started",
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
		if err := handler.Process(ctx, msg); err != nil {
			r.log.Error("process raw message failed", "error", err,
				"partition", msg.Partition, "offset", msg.Offset)
			continue
		}
		if err := reader.CommitMessages(ctx, msg); err != nil {
			r.log.Error("commit failed", "error", err, "partition", msg.Partition, "offset", msg.Offset)
		}
	}
}

func boolToGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}
