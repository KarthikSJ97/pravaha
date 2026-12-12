package consumer

import (
	"context"
	"errors"
	"log/slog"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/KarthikSJ97/pravaha/src/internal/quarantine"
	sinkconfig "github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/config"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/batch"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/commit"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/land"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/offsets"
	"github.com/KarthikSJ97/pravaha/src/sinks/osm-hdfs/internal/sinkcheckpoint"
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
	store, err := sinkcheckpoint.OpenFile(r.cfg.CheckpointPath)
	if err != nil {
		r.log.Error("sink checkpoint store failed", "error", err)
		<-ctx.Done()
		return
	}
	qWriter, err := quarantine.NewWriter(r.cfg.QuarantinePath, r.cfg.QuarantineMaxPayloadBytes)
	if err != nil {
		r.log.Error("quarantine writer failed", "error", err)
		<-ctx.Done()
		return
	}
	finalizer := commit.Finalizer{
		Topic:          r.cfg.NormalizedTopic,
		PathPrefix:     r.cfg.HDFSPathPrefix,
		Lander:         lander,
		Checkpoint:     store,
		CheckpointPath: r.cfg.CheckpointPath,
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
		"ingestion_mode", r.cfg.IngestionMode,
		"replay_run_id", r.cfg.ReplayRunID,
		"topic", r.cfg.NormalizedTopic,
		"group", r.cfg.ConsumerGroup,
		"hdfs_root", lander.Root(),
		"hdfs_path_prefix", r.cfg.HDFSPathPrefix,
		"checkpoint_path", r.cfg.CheckpointPath,
		"batch_max_records", r.cfg.BatchMaxRecords,
		"batch_max_bytes", r.cfg.BatchMaxBytes,
	)

	var (
		pending        []kafka.Message
		batchPartition = -1
		batchLastOff   int64 = -1
	)

	flush := func(msgs []kafka.Message) error {
		if acc.Len() == 0 {
			return nil
		}
		data := acc.Bytes()
		res, err := finalizer.Finalize(msgs, data, acc.Len())
		if err != nil {
			r.met.IncCounter(r.cfg.MetricLandErrorsTotal)
			return err
		}
		rec := acc.Len()
		r.met.IncCounter(r.cfg.MetricBatchesCommitted)
		r.met.IncCounter(r.cfg.MetricManifestsCommitted)
		for i := 0; i < rec; i++ {
			r.met.IncCounter(r.cfg.MetricRecordsCommitted)
		}
		r.log.Info("hdfs batch committed",
			"batch_id", res.Manifest.BatchID,
			"path", res.Manifest.DataPath,
			"manifest_skipped", res.Skipped,
			"records", rec,
			"partition", res.Manifest.OffsetRanges[0].Partition,
			"first_offset", res.Manifest.OffsetRanges[0].FirstOffset,
			"last_offset", res.Manifest.OffsetRanges[0].LastOffset,
		)
		acc.Reset()
		batchPartition = -1
		batchLastOff = -1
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

		if err := store.ValidateNext(r.cfg.NormalizedTopic, msg.Partition, msg.Offset); err != nil {
			if errors.Is(err, sinkcheckpoint.ErrAlreadyProcessed) {
				if acc.Len() > 0 {
					if flushErr := flush(pending); flushErr != nil {
						r.log.Error("flush before checkpoint skip failed", "error", flushErr)
						continue
					}
					pending = pending[:0]
				}
				r.met.IncCounter(r.cfg.MetricCheckpointSkipTotal)
				if err := reader.CommitMessages(ctx, msg); err != nil {
					r.met.IncCounter(r.cfg.MetricConsumeErrorsTotal)
					r.log.Error("commit skipped offset failed", "error", err)
				}
				continue
			}
			r.met.IncCounter(r.cfg.MetricCheckpointErrorsTotal)
			r.log.Error("checkpoint validation failed", "error", err,
				"partition", msg.Partition, "offset", msg.Offset)
			continue
		}

		if _, err := envelope.ParseAndValidate(msg.Value); err != nil {
			if acc.Len() > 0 {
				if flushErr := flush(pending); flushErr != nil {
					r.log.Error("flush before quarantine failed", "error", flushErr)
					continue
				}
				pending = pending[:0]
			}
			if err := r.quarantineEnvelope(qWriter, store, msg, err); err != nil {
				r.met.IncCounter(r.cfg.MetricLandErrorsTotal)
				r.log.Error("quarantine envelope failed", "error", err)
				continue
			}
			r.met.IncCounter(r.cfg.MetricQuarantineTotal)
			if err := reader.CommitMessages(ctx, msg); err != nil {
				r.met.IncCounter(r.cfg.MetricConsumeErrorsTotal)
				r.log.Error("commit quarantined offset failed", "error", err)
			}
			continue
		}

		if acc.Len() > 0 && msg.Partition != batchPartition {
			if flushErr := flush(pending); flushErr != nil {
				r.log.Error("flush failed", "error", flushErr)
				continue
			}
			pending = pending[:0]
		}

		if acc.Len() == 0 {
			batchPartition = msg.Partition
			batchLastOff = -1
		}
		if batchLastOff >= 0 && msg.Offset != batchLastOff+1 {
			r.met.IncCounter(r.cfg.MetricCheckpointErrorsTotal)
			r.log.Error("non-contiguous batch offsets",
				"partition", msg.Partition,
				"expected", batchLastOff+1,
				"got", msg.Offset)
			continue
		}

		if err := acc.Add(msg.Value); err != nil {
			if flushErr := flush(pending); flushErr != nil {
				r.log.Error("flush failed", "error", flushErr)
				continue
			}
			pending = pending[:0]
			batchPartition = msg.Partition
			batchLastOff = -1
			if err := acc.Add(msg.Value); err != nil {
				r.met.IncCounter(r.cfg.MetricLandErrorsTotal)
				r.log.Error("add to batch failed", "error", err)
				continue
			}
		}
		pending = append(pending, msg)
		batchLastOff = msg.Offset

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

func (r *Runner) quarantineEnvelope(q *quarantine.Writer, store *sinkcheckpoint.Store, msg kafka.Message, cause error) error {
	b64, truncated := q.EncodePayload(msg.Value)
	if _, err := q.Write(quarantine.Record{
		Stage:            "osm_hdfs_sink_envelope",
		Reason:           "envelope_invalid",
		Error:            cause.Error(),
		SourceTopic:      msg.Topic,
		Partition:        msg.Partition,
		Offset:           msg.Offset,
		PayloadBase64:    b64,
		PayloadTruncated: truncated,
	}); err != nil {
		return err
	}
	return store.SaveRange(msg.Topic, offsets.Range{
		Partition: msg.Partition, FirstOffset: msg.Offset, LastOffset: msg.Offset,
	})
}