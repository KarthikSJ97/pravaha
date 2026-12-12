package publish

import (
	"context"
	"fmt"
	"strconv"
	"time"

	runnerconfig "github.com/KarthikSJ97/pravaha/src/replay-runner/internal/config"
	dataset "github.com/KarthikSJ97/pravaha/src/contracts/replay-dataset/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/githubarchive"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkaadmin"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
	"github.com/segmentio/kafka-go"
)

type Kafka struct {
	writer *kafka.Writer
	runID  string
}

func NewKafka(cfg runnerconfig.Config, topic string, acks kafka.RequiredAcks) (*Kafka, error) {
	if len(cfg.KafkaBrokers) == 0 {
		return nil, fmt.Errorf("kafka brokers required")
	}
	w := &kafka.Writer{
		Addr:         kafka.TCP(cfg.KafkaBrokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: acks,
		Async:        false,
		BatchTimeout: 10 * time.Millisecond,
	}
	if cfg.KafkaClientID != "" {
		w.Transport = &kafka.Transport{ClientID: cfg.KafkaClientID}
	}
	return &Kafka{writer: w, runID: cfg.RunID}, nil
}

func (k *Kafka) PublishUnit(ctx context.Context, source string, unit dataset.Unit, payload []byte) error {
	msg, err := messageForSource(source, unit, payload, k.runID)
	if err != nil {
		return err
	}
	if err := k.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka publish seq %d: %w", unit.Sequence, err)
	}
	return nil
}

func (k *Kafka) Close() error {
	if k.writer == nil {
		return nil
	}
	return k.writer.Close()
}

func EnsureTopic(brokers []string, topic string, partitions, replicationFactor int) error {
	return kafkaadmin.EnsureTopic(brokers, topic, partitions, replicationFactor)
}

func messageForSource(source string, unit dataset.Unit, payload []byte, runID string) (kafka.Message, error) {
	switch source {
	case replay.SourceOSM:
		unitID := fmt.Sprintf("osm:replication:%d", unit.Sequence)
		return kafka.Message{
			Key:   []byte(unitID),
			Value: payload,
			Headers: []kafka.Header{
				{Key: "pravaha-source-unit-id", Value: []byte(unitID)},
				{Key: "pravaha-osm-replication-sequence", Value: []byte(strconv.FormatInt(unit.Sequence, 10))},
				{Key: "pravaha-payload-format", Value: []byte(unit.PayloadFormat)},
				{Key: "pravaha-replay-run-id", Value: []byte(runID)},
			},
		}, nil
	case replay.SourceGitHub:
		id, err := githubarchive.EventID(payload)
		if err != nil {
			return kafka.Message{}, err
		}
		unitID := githubarchive.SourceUnitID(id)
		line := make([]byte, len(payload))
		copy(line, payload)
		return kafka.Message{
			Key:   []byte(id),
			Value: line,
			Headers: []kafka.Header{
				{Key: "pravaha-source-unit-id", Value: []byte(unitID)},
				{Key: "pravaha-github-archive-hour", Value: []byte("replay")},
				{Key: "pravaha-payload-format", Value: []byte("github.archive.event+json")},
				{Key: "pravaha-replay-run-id", Value: []byte(runID)},
			},
		}, nil
	default:
		return kafka.Message{}, fmt.Errorf("unsupported replay source %q", source)
	}
}