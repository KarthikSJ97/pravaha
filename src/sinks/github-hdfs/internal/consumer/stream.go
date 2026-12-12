package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/KarthikSJ97/pravaha/src/internal/quarantine"
	sinkconfig "github.com/KarthikSJ97/pravaha/src/sinks/github-hdfs/internal/config"
	"github.com/KarthikSJ97/pravaha/src/sinks/github-hdfs/internal/commit"
	"github.com/KarthikSJ97/pravaha/src/sinks/github-hdfs/internal/manifest"
	"github.com/KarthikSJ97/pravaha/src/internal/hdfssink/batch"
	"github.com/KarthikSJ97/pravaha/src/internal/hdfssink/land"
	"github.com/KarthikSJ97/pravaha/src/internal/hdfssink/offsets"
	"github.com/KarthikSJ97/pravaha/src/internal/hdfssink/sinkcheckpoint"
	"github.com/segmentio/kafka-go"
)

// RunStream consumes one topic and lands batches to HDFS.
func RunStream(
	ctx context.Context,
	log *slog.Logger,
	met *metrics.Registry,
	rootCfg sinkconfig.Config,
	streamCfg sinkconfig.StreamConfig,
	layout manifest.Layout,
	envelopeSchemaVersion int,
) error {
	lander, err := land.NewFilesystem(rootCfg.HDFSDevRoot)
	if err != nil {
		return err
	}
	store, err := sinkcheckpoint.OpenFile(streamCfg.CheckpointPath)
	if err != nil {
		return err
	}
	qWriter, err := quarantine.NewWriter(streamCfg.QuarantinePath, rootCfg.QuarantineMaxBytes)
	if err != nil {
		return err
	}
	finalizer := commit.Finalizer{
		Topic:                 streamCfg.Topic,
		PathPrefix:            rootCfg.HDFSPathPrefix,
		Layout:                layout,
		EnvelopeSchemaVersion: envelopeSchemaVersion,
		Lander:                lander,
		Checkpoint:            store,
	}
	acc, err := batch.New(rootCfg.BatchMaxRecords, rootCfg.BatchMaxBytes)
	if err != nil {
		return err
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     rootCfg.KafkaBrokers,
		GroupID:     streamCfg.ConsumerGroup,
		Topic:       streamCfg.Topic,
		MinBytes:    1,
		MaxBytes:    10 << 20,
		StartOffset: kafka.FirstOffset,
	})
	defer func() { _ = reader.Close() }()

	log.Info("github hdfs stream started",
		"stream", layout.StreamName(),
		"topic", streamCfg.Topic,
		"group", streamCfg.ConsumerGroup,
		"hdfs_root", lander.Root(),
	)

	var (
		pending        []kafka.Message
		batchPartition = -1
		batchLastOff   int64 = -1
	)
	metKeys := streamCfg.Metrics

	flush := func(msgs []kafka.Message) error {
		if acc.Len() == 0 {
			return nil
		}
		data := acc.Bytes()
		res, err := finalizer.Finalize(msgs, data, acc.Len())
		if err != nil {
			met.IncCounter(metKeys.LandErrorsTotal)
			return err
		}
		rec := acc.Len()
		met.IncCounter(metKeys.BatchesCommitted)
		met.IncCounter(metKeys.ManifestsCommitted)
		for i := 0; i < rec; i++ {
			met.IncCounter(metKeys.RecordsCommitted)
		}
		log.Info("github hdfs batch committed",
			"stream", layout.StreamName(),
			"batch_id", res.Manifest.BatchID,
			"path", res.Manifest.DataPath,
			"records", rec,
		)
		acc.Reset()
		batchPartition = -1
		batchLastOff = -1
		if err := reader.CommitMessages(ctx, msgs...); err != nil {
			met.IncCounter(metKeys.ConsumeErrorsTotal)
			return err
		}
		return nil
	}

	for {
		if ctx.Err() != nil {
			return nil
		}
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			met.IncCounter(metKeys.ConsumeErrorsTotal)
			log.Error("fetch failed", "stream", layout.StreamName(), "error", err)
			continue
		}

		if err := store.ValidateNext(streamCfg.Topic, msg.Partition, msg.Offset); err != nil {
			if errors.Is(err, sinkcheckpoint.ErrAlreadyProcessed) {
				if acc.Len() > 0 {
					if flushErr := flush(pending); flushErr != nil {
						log.Error("flush before checkpoint skip failed", "error", flushErr)
						continue
					}
					pending = pending[:0]
				}
				met.IncCounter(metKeys.CheckpointSkipTotal)
				if err := reader.CommitMessages(ctx, msg); err != nil {
					met.IncCounter(metKeys.ConsumeErrorsTotal)
				}
				continue
			}
			met.IncCounter(metKeys.CheckpointErrorsTotal)
			log.Error("checkpoint validation failed", "error", err, "stream", layout.StreamName())
			continue
		}

		if err := validateMessage(layout, msg.Value); err != nil {
			if acc.Len() > 0 {
				if flushErr := flush(pending); flushErr != nil {
					log.Error("flush before quarantine failed", "error", flushErr)
					continue
				}
				pending = pending[:0]
			}
			if err := quarantineMessage(qWriter, store, layout.StreamName(), msg, err); err != nil {
				met.IncCounter(metKeys.LandErrorsTotal)
				continue
			}
			met.IncCounter(metKeys.QuarantineTotal)
			if err := reader.CommitMessages(ctx, msg); err != nil {
				met.IncCounter(metKeys.ConsumeErrorsTotal)
			}
			continue
		}

		if acc.Len() > 0 && msg.Partition != batchPartition {
			if flushErr := flush(pending); flushErr != nil {
				log.Error("flush failed", "error", flushErr)
				continue
			}
			pending = pending[:0]
		}
		if acc.Len() == 0 {
			batchPartition = msg.Partition
			batchLastOff = -1
		}
		if batchLastOff >= 0 && msg.Offset != batchLastOff+1 {
			met.IncCounter(metKeys.CheckpointErrorsTotal)
			log.Error("non-contiguous batch offsets", "stream", layout.StreamName(),
				"expected", batchLastOff+1, "got", msg.Offset)
			continue
		}

		if err := acc.Add(msg.Value); err != nil {
			if flushErr := flush(pending); flushErr != nil {
				log.Error("flush failed", "error", flushErr)
				continue
			}
			pending = pending[:0]
			batchPartition = msg.Partition
			batchLastOff = -1
			if err := acc.Add(msg.Value); err != nil {
				met.IncCounter(metKeys.LandErrorsTotal)
				continue
			}
		}
		pending = append(pending, msg)
		batchLastOff = msg.Offset

		if acc.Ready() {
			if err := flush(pending); err != nil {
				log.Error("flush failed", "error", err)
				continue
			}
			pending = pending[:0]
		}
	}
}

func validateMessage(layout manifest.Layout, value []byte) error {
	switch layout.StreamName() {
	case "normalized":
		_, err := envelope.ParseAndValidate(value)
		return err
	case "raw":
		if len(value) == 0 || !json.Valid(value) {
			return errors.New("invalid raw json")
		}
		return nil
	default:
		return errors.New("unknown stream layout")
	}
}

func quarantineMessage(q *quarantine.Writer, store *sinkcheckpoint.Store, streamName string, msg kafka.Message, cause error) error {
	b64, truncated := q.EncodePayload(msg.Value)
	stage := "github_hdfs_sink_" + streamName
	if _, err := q.Write(quarantine.Record{
		Stage:            stage,
		Reason:           "message_invalid",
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