package consumer

import (
	"context"
	"log/slog"

	"github.com/KarthikSJ97/pravaha/src/internal/kafkaadmin"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/KarthikSJ97/pravaha/src/internal/quarantine"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
	githubnorm "github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/config"
	"github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/parsercheckpoint"
	"github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/publish"
	"github.com/segmentio/kafka-go"
)

// Runner hosts the raw-topic consumer and normalized publisher.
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

	acks, err := githubnorm.ParseKafkaRequiredAcks(r.cfg.KafkaRequiredAcks)
	if err != nil {
		r.log.Error("kafka acks config invalid", "error", err)
		<-ctx.Done()
		return
	}
	if r.cfg.IngestionMode == replay.ModeReplay {
		if err := kafkaadmin.EnsureTopic(
			r.cfg.KafkaBrokers,
			r.cfg.NormalizedOutTopic,
			kafkatopics.DevReplicationPartitions,
			1,
		); err != nil {
			r.log.Error("ensure replay normalized topic", "error", err, "topic", r.cfg.NormalizedOutTopic)
			<-ctx.Done()
			return
		}
	}
	pub, err := publish.NewKafkaPublisher(r.cfg, acks)
	if err != nil {
		r.log.Error("normalized publisher failed", "error", err)
		<-ctx.Done()
		return
	}
	defer func() {
		if err := pub.Close(); err != nil {
			r.log.Error("publisher close failed", "error", err)
		}
	}()

	store, err := parsercheckpoint.OpenFile(r.cfg.CheckpointPath)
	if err != nil {
		r.log.Error("parser checkpoint store failed", "error", err)
		<-ctx.Done()
		return
	}
	qWriter, err := quarantine.NewWriter(r.cfg.QuarantinePath, r.cfg.QuarantineMaxPayloadBytes)
	if err != nil {
		r.log.Error("quarantine writer failed", "error", err)
		<-ctx.Done()
		return
	}

	handler := NewHandler(r.cfg, r.log, r.met, pub, store, qWriter)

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
		"ingestion_mode", r.cfg.IngestionMode,
		"replay_run_id", r.cfg.ReplayRunID,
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
