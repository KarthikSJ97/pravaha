package rawpublish

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/checkpoint"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

type memProducer struct {
	mu    sync.Mutex
	calls []int64
	err   error
}

func (m *memProducer) PublishDiff(_ context.Context, sequence int64, _ []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.calls = append(m.calls, sequence)
	return nil
}

func (m *memProducer) Close() error { return nil }

func (m *memProducer) sequences() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := append([]int64(nil), m.calls...)
	return out
}

func testPublisherConfig(t *testing.T) osmconfig.Config {
	t.Helper()
	return osmconfig.Config{
		RawTopic:                      "pravaha.osm.raw.replication",
		MetricKafkaPublishTotal:       "pravaha_osm_kafka_publish_total",
		MetricKafkaPublishErrorsTotal: "pravaha_osm_kafka_publish_errors_total",
		MetricCheckpointSequence:      "pravaha_osm_checkpoint_sequence",
	}
}

func TestPublisherKafkaThenCheckpoint(t *testing.T) {
	store, err := checkpoint.OpenFile(filepath.Join(t.TempDir(), "c.json"))
	if err != nil {
		t.Fatal(err)
	}
	prod := &memProducer{}
	cfg := testPublisherConfig(t)
	pub := NewPublisher(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), prod, store)

	ctx := context.Background()
	if err := pub.Handle(ctx, 7, []byte("body")); err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.Load()
	if err != nil || !ok || got != 7 {
		t.Fatalf("checkpoint %d ok=%v err=%v", got, ok, err)
	}
	if seqs := prod.sequences(); len(seqs) != 1 || seqs[0] != 7 {
		t.Fatalf("produce calls: %v", seqs)
	}
}

func TestPublisherDoesNotCheckpointOnKafkaError(t *testing.T) {
	store, err := checkpoint.OpenFile(filepath.Join(t.TempDir(), "c.json"))
	if err != nil {
		t.Fatal(err)
	}
	prod := &memProducer{err: context.DeadlineExceeded}
	pub := NewPublisher(testPublisherConfig(t), slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), prod, store)

	if err := pub.Handle(context.Background(), 1, []byte("x")); err == nil {
		t.Fatal("expected error")
	}
	if _, ok, _ := store.Load(); ok {
		t.Fatal("checkpoint should be empty")
	}
}

func TestRestartMayDuplicateBeforeCheckpoint(t *testing.T) {
	store, err := checkpoint.OpenFile(filepath.Join(t.TempDir(), "c.json"))
	if err != nil {
		t.Fatal(err)
	}
	prod := &memProducer{}
	pub := NewPublisher(testPublisherConfig(t), slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), prod, store)

	if err := prod.PublishDiff(context.Background(), 3, []byte("diff")); err != nil {
		t.Fatal(err)
	}
	if err := pub.Handle(context.Background(), 3, []byte("diff")); err != nil {
		t.Fatal(err)
	}
	if err := pub.Handle(context.Background(), 3, []byte("diff")); err != nil {
		t.Fatal(err)
	}
	if seqs := prod.sequences(); len(seqs) != 3 {
		t.Fatalf("expected duplicate publishes detectable, got %v", seqs)
	}
	got, ok, err := store.Load()
	if err != nil || !ok || got != 3 {
		t.Fatalf("checkpoint %d ok=%v err=%v", got, ok, err)
	}
}