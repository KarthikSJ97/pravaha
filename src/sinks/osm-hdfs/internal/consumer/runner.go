package consumer

import (
	"context"
	"log/slog"
	"time"

	sinkconfig "github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/config"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/batch"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/land"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/segmentio/kafka-go"
)

type Runner struct {
	cfg sinkconfig.Config
	log *slog.Logger
	met *metrics.Registry
}

func New(cfg sinkconfig.Config, log *slog.Logger, met *metrics.Registry) *Runner {
	return &Runner{cfg: cfg, log: log, met: met}
}

func (r *Runner) Run(ctx context.Context) {
	r.met.SetGauge(r.cfg.WorkerEnabledMetric, boolToGauge(r.cfg.WorkerEnabled))
	if !r.cfg.WorkerEnabled {
		r.log.Info("hdfs sink worker disabled")
		<-ctx.Done()
		return
	}

	lander, err := land.NewFilesystem(r.cfg.HDFSDevRoot)
	if err != nil {
		r.log.Error("land filesystem init failed", "error", err)
		<-ctx.Done()
		return
	}
	acc, err := batch.New(r.cfg.BatchMaxRecords, r.cfg.BatchMaxBytes)
	if err != nil {
		r.log.Error("batch config invalid", "error", err)
		<-ctx.Done()
		return
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     r.cfg.KafkaBrokers,
		GroupID:     r.cfg.ConsumerGroup,
		Topic:       r.cfg.NormalizedTopic,
		MinBytes:    1,
		MaxBytes:    10 << 20,
		StartOffset: kafka.FirstOffset,
	})
	defer func() {
		_ = reader.Close()
	}()

	r.log.Info("hdfs sink consumer started",
		"topic", r.cfg.NormalizedTopic,
		"group", r.cfg.ConsumerGroup,
		"hdfs_root", lander.Root(),
		"batch_max_records", r.cfg.BatchMaxRecords,
		"batch_max_bytes", r.cfg.BatchMaxBytes,
	)

	var pending []kafka.Message

	flush := func(msgs []kafka.Message) error {
		if acc.Len() == 0 {
			return nil
		}
		path := batch.ObjectPath(time.Now().UTC())
		if err := lander.CommitBatch(path, acc.Bytes()); err != nil {
			r.met.IncCounter(r.cfg.MetricLandErrorsTotal)
			return err
		}
		rec := acc.Len()
		r.met.IncCounter(r.cfg.MetricBatchesCommitted)
		for i := 0; i < rec; i++ {
			r.met.IncCounter(r.cfg.MetricRecordsCommitted)
		}
		r.log.Info("hdfs batch committed",
			"path", path,
			"records", rec,
			"bytes", len(acc.Bytes()),
		)
		acc.Reset()
		if err := reader.CommitMessages(ctx, msgs...); err != nil {
			r.met.IncCounter(r.cfg.MetricConsumeErrorsTotal)
			return err
		}
		return nil
	}

	for {
		if ctx.Err() != nil {
			return
		}
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.met.IncCounter(r.cfg.MetricConsumeErrorsTotal)
			r.log.Error("fetch failed", "error", err)
			continue
		}
		if err := acc.Add(msg.Value); err != nil {
			if flushErr := flush(pending); flushErr != nil {
				r.log.Error("flush failed", "error", flushErr)
				continue
			}
			pending = pending[:0]
			pending = append(pending, msg)
			if err := acc.Add(msg.Value); err != nil {
				r.met.IncCounter(r.cfg.MetricLandErrorsTotal)
				r.log.Error("add to batch failed", "error", err)
				continue
			}
		} else {
			pending = append(pending, msg)
		}
		if acc.Ready() {
			if err := flush(pending); err != nil {
				r.log.Error("flush failed", "error", err)
				continue
			}
			pending = pending[:0]
		}
	}
}

func boolToGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}