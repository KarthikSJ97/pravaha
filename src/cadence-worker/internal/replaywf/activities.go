package replaywf

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	dataset "github.com/KarthikSJ97/pravaha/src/contracts/replay-dataset/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkaadmin"
	"github.com/segmentio/kafka-go"
	"go.uber.org/cadence/activity"
)

// Activities holds Kafka settings for ReplayPublish (injected by the worker process).
type Activities struct {
	Brokers           []string
	TopicPartitions   int
	ReplicationFactor int
	KafkaClientID     string
	KafkaRequiredAcks string
}

func (a *Activities) partitions() int {
	if a == nil || a.TopicPartitions <= 0 {
		return 6
	}
	return a.TopicPartitions
}

func (a *Activities) replication() int {
	if a == nil || a.ReplicationFactor <= 0 {
		return 1
	}
	return a.ReplicationFactor
}

// Plan is ReplayPlan: isolation names + dataset unit count (no Kafka).
func (a *Activities) Plan(ctx context.Context, in Input) (Result, error) {
	_ = ctx
	return Plan(in)
}

// Publish is ReplayPublish: create isolated topics and write dataset units to raw.
func (a *Activities) Publish(ctx context.Context, in Input) (Result, error) {
	planned, err := Plan(in)
	if err != nil {
		return Result{}, err
	}
	if a == nil || len(a.Brokers) == 0 {
		return Result{}, fmt.Errorf("kafka brokers required for ReplayPublish")
	}
	parts := a.partitions()
	rf := a.replication()
	if err := kafkaadmin.EnsureTopic(a.Brokers, planned.RawTopic, parts, rf); err != nil {
		return Result{}, fmt.Errorf("ensure raw topic: %w", err)
	}
	if err := kafkaadmin.EnsureTopic(a.Brokers, planned.NormalizedTopic, parts, rf); err != nil {
		return Result{}, fmt.Errorf("ensure normalized topic: %w", err)
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(a.Brokers...),
		Topic:        planned.RawTopic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: parseAcks(a.KafkaRequiredAcks),
		Async:        false,
		BatchTimeout: 10 * time.Millisecond,
	}
	if a.KafkaClientID != "" {
		writer.Transport = &kafka.Transport{ClientID: a.KafkaClientID}
	}
	defer func() { _ = writer.Close() }()

	manifest, root, err := dataset.LoadManifest(in.DatasetManifestPath)
	if err != nil {
		return Result{}, err
	}
	interval := pacingInterval(in.MessagesPerSecond, in.SpeedMultiplier)
	published := 0
	for i, unit := range manifest.Units {
		if err := ctx.Err(); err != nil {
			return planned, err
		}
		activity.RecordHeartbeat(ctx, i)
		if i > 0 && interval > 0 {
			select {
			case <-ctx.Done():
				return planned, ctx.Err()
			case <-time.After(interval):
			}
		}
		path := filepath.Join(root, filepath.FromSlash(unit.RelativePath))
		payload, err := os.ReadFile(path)
		if err != nil {
			return planned, fmt.Errorf("read unit %d: %w", unit.Sequence, err)
		}
		unitID := fmt.Sprintf("osm:replication:%d", unit.Sequence)
		msg := kafka.Message{
			Key:   []byte(unitID),
			Value: payload,
			Headers: []kafka.Header{
				{Key: "pravaha-source-unit-id", Value: []byte(unitID)},
				{Key: "pravaha-osm-replication-sequence", Value: []byte(strconv.FormatInt(unit.Sequence, 10))},
				{Key: "pravaha-payload-format", Value: []byte(unit.PayloadFormat)},
				{Key: "pravaha-replay-run-id", Value: []byte(planned.RunID)},
			},
		}
		if err := writer.WriteMessages(ctx, msg); err != nil {
			return planned, fmt.Errorf("kafka publish seq %d: %w", unit.Sequence, err)
		}
		published++
	}
	planned.UnitsPublished = published
	return planned, nil
}

func pacingInterval(msgsPerSec, speedMultiplier float64) time.Duration {
	if msgsPerSec <= 0 {
		return 0
	}
	if speedMultiplier <= 0 {
		speedMultiplier = 1
	}
	sec := 1.0 / (msgsPerSec * speedMultiplier)
	return time.Duration(float64(time.Second) * sec)
}

func parseAcks(v string) kafka.RequiredAcks {
	switch strings.TrimSpace(strings.ToLower(v)) {
	case "all", "-1":
		return kafka.RequireAll
	case "0", "none":
		return kafka.RequireNone
	default:
		return kafka.RequireOne
	}
}
