package consumer

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/quarantine"
	normconfig "github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/config"
	"github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/parsercheckpoint"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/segmentio/kafka-go"
)

type memPublisher struct {
	events []envelope.Envelope
}

func (m *memPublisher) Publish(_ context.Context, e envelope.Envelope) error {
	m.events = append(m.events, e)
	return nil
}

func (m *memPublisher) Close() error { return nil }

func testHandlerCfg() normconfig.Config {
	return normconfig.Config{
		MetricRawMessagesTotal:        "raw_total",
		MetricEventsPublishedTotal:    "events_total",
		MetricParseErrorsTotal:        "parse_errors",
		MetricPublishErrorsTotal:      "pub_errors",
		MetricCheckpointSkipTotal:     "checkpoint_skip",
		MetricCheckpointErrorsTotal: "checkpoint_errors",
		MetricQuarantineTotal:       "quarantine_total",
	}
}

func TestHandlerProcessFixture(t *testing.T) {
	path := filepath.Join("..", "osc", "testdata", "minimal.osc.xml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	mem := &memPublisher{}
	h := NewHandler(testHandlerCfg(), slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), mem, nil, nil)

	msg := kafka.Message{
		Topic: "pravaha.osm.raw.replication", Partition: 0, Offset: 1,
		Value: data,
		Headers: []kafka.Header{
			{Key: "pravaha-osm-replication-sequence", Value: []byte("99")},
		},
	}
	if err := h.Process(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(mem.events) != 3 {
		t.Fatalf("published %d events", len(mem.events))
	}
	if mem.events[0].SourceEventID != "osm:99:node:100:v1:create" {
		t.Fatalf("id %q", mem.events[0].SourceEventID)
	}
}

func TestHandlerSkipsCheckpointedOffset(t *testing.T) {
	store, err := parsercheckpoint.OpenFile(filepath.Join(t.TempDir(), "p.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save("t", 0, 5, 42); err != nil {
		t.Fatal(err)
	}
	mem := &memPublisher{}
	h := NewHandler(testHandlerCfg(), slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), mem, store, nil)

	msg := kafka.Message{Topic: "t", Partition: 0, Offset: 5, Value: []byte("x")}
	if err := h.Process(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(mem.events) != 0 {
		t.Fatalf("expected skip, published %d", len(mem.events))
	}
}

func TestHandlerQuarantinesParseFailure(t *testing.T) {
	qRoot := filepath.Join(t.TempDir(), "q")
	q, err := quarantine.NewWriter(qRoot, 4096)
	if err != nil {
		t.Fatal(err)
	}
	store, err := parsercheckpoint.OpenFile(filepath.Join(t.TempDir(), "p.json"))
	if err != nil {
		t.Fatal(err)
	}
	mem := &memPublisher{}
	h := NewHandler(testHandlerCfg(), slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), mem, store, q)

	msg := kafka.Message{
		Topic: "t", Partition: 0, Offset: 9, Value: []byte("not-xml"),
		Headers: []kafka.Header{{Key: "pravaha-osm-replication-sequence", Value: []byte("1")}},
	}
	if err := h.Process(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(mem.events) != 0 {
		t.Fatal("should not publish")
	}
	var files []string
	_ = filepath.WalkDir(qRoot, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && filepath.Ext(path) == ".json" {
			files = append(files, path)
		}
		return nil
	})
	if len(files) == 0 {
		t.Fatal("quarantine file missing")
	}
}