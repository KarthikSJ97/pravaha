package publish

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	runnerconfig "github.com/KarthikSJ97/pravaha/src/replay-runner/internal/config"
	dataset "github.com/KarthikSJ97/pravaha/src/contracts/replay-dataset/v1"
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

func (k *Kafka) PublishUnit(ctx context.Context, unit dataset.Unit, payload []byte) error {
	unitID := fmt.Sprintf("osm:replication:%d", unit.Sequence)
	format := unit.PayloadFormat
	msg := kafka.Message{
		Key:   []byte(unitID),
		Value: payload,
		Headers: []kafka.Header{
			{Key: "pravaha-source-unit-id", Value: []byte(unitID)},
			{Key: "pravaha-osm-replication-sequence", Value: []byte(strconv.FormatInt(unit.Sequence, 10))},
			{Key: "pravaha-payload-format", Value: []byte(format)},
			{Key: "pravaha-replay-run-id", Value: []byte(k.runID)},
		},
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
	if len(brokers) == 0 {
		return fmt.Errorf("brokers required")
	}
	conn, err := kafka.Dial("tcp", brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	addr := strings.TrimSpace(controller.Host)
	if addr == "" {
		addr = brokers[0]
	}
	ctrlConn, err := kafka.Dial("tcp", fmt.Sprintf("%s:%d", addr, controller.Port))
	if err != nil {
		return err
	}
	defer ctrlConn.Close()
	err = ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: replicationFactor,
	})
	if err != nil && !topicExistsErr(err) {
		return err
	}
	return nil
}

func topicExistsErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exists") || strings.Contains(msg, "topic_exists")
}