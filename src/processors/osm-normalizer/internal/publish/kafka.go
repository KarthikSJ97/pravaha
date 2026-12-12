package publish

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	normconfig "github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/config"
	"github.com/segmentio/kafka-go"
)

// KafkaPublisher writes envelope JSON to the normalized topic.
type KafkaPublisher struct {
	writer *kafka.Writer
	topic  string
}

func NewKafkaPublisher(cfg normconfig.Config, acks kafka.RequiredAcks) (*KafkaPublisher, error) {
	if len(cfg.KafkaBrokers) == 0 {
		return nil, fmt.Errorf("kafka brokers required")
	}
	if strings.TrimSpace(cfg.NormalizedOutTopic) == "" {
		return nil, fmt.Errorf("normalized topic required")
	}
	w := &kafka.Writer{
		Addr:         kafka.TCP(cfg.KafkaBrokers...),
		Topic:        cfg.NormalizedOutTopic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: acks,
		Async:        false,
		BatchTimeout: 10 * time.Millisecond,
	}
	if cfg.KafkaClientID != "" {
		w.Transport = &kafka.Transport{ClientID: cfg.KafkaClientID}
	}
	return &KafkaPublisher{writer: w, topic: cfg.NormalizedOutTopic}, nil
}

func (p *KafkaPublisher) Publish(ctx context.Context, e envelope.Envelope) error {
	if err := e.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	msg := kafka.Message{
		Key:   []byte(e.SourceEventID),
		Value: body,
		Headers: []kafka.Header{
			{Key: "pravaha-source-event-id", Value: []byte(e.SourceEventID)},
			{Key: "pravaha-payload-format", Value: []byte(e.PayloadFormat)},
		},
	}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("normalized publish: %w", err)
	}
	return nil
}

func (p *KafkaPublisher) Close() error {
	if p.writer == nil {
		return nil
	}
	return p.writer.Close()
}