//go:build integration

package rawpublish

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/checkpoint"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func TestKafkaPublishIntegration(t *testing.T) {
	brokers := os.Getenv("PRAVAHA_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("PRAVAHA_KAFKA_BROKERS not set")
	}
	osmconfig.SetTestEnv(t)
	// After SetTestEnv: it clears brokers for unit tests; integration needs a real broker.
	t.Setenv("PRAVAHA_KAFKA_BROKERS", brokers)
	t.Setenv("PRAVAHA_OSM_RAW_TOPIC", kafkatopics.OSMRawReplication)
	t.Setenv("PRAVAHA_OSM_KAFKA_CLIENT_ID", "osm-connector-integration")

	cfg, err := osmconfig.Load()
	if err != nil {
		t.Fatal(err)
	}
	acks, err := osmconfig.ParseKafkaRequiredAcks(cfg.KafkaRequiredAcks)
	if err != nil {
		t.Fatal(err)
	}
	producer, err := NewKafkaProducer(cfg, acks)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	store, err := checkpoint.OpenFile(filepath.Join(t.TempDir(), "c.json"))
	if err != nil {
		t.Fatal(err)
	}
	pub := NewPublisher(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("integration"), producer, store)

	seq := time.Now().UnixNano()
	body := []byte("integration-test-payload")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pub.Handle(ctx, seq, body); err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.Load()
	if err != nil || !ok || got != seq {
		t.Fatalf("checkpoint seq %d ok=%v err=%v", got, ok, err)
	}
}