package consumer

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	githubnorm "github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/config"
	"github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/gharchive"
	"github.com/KarthikSJ97/pravaha/src/processors/github-normalizer/internal/parsercheckpoint"
	"github.com/segmentio/kafka-go"
)

type memPublisher struct {
	events []envelope.Envelope
}

func (m *memPublisher) Publish(_ context.Context, e envelope.Envelope) error {
	m.events = append(m.events, e)
	return nil
}

func testHandlerCfg() githubnorm.Config {
	return githubnorm.Config{
		MetricRawMessagesTotal:      "raw_total",
		MetricEventsPublishedTotal:  "events_total",
		MetricParseErrorsTotal:      "parse_errors",
		MetricPublishErrorsTotal:    "pub_errors",
		MetricCheckpointSkipTotal:   "checkpoint_skip",
		MetricCheckpointErrorsTotal: "checkpoint_errors",
		MetricQuarantineTotal:       "quarantine_total",
	}
}

func loadMinimalFixture(t *testing.T) []byte {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("caller")
	}
	path := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "contracts", "github-event", "v1", "testdata", "minimal.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestHandlerProcessFixture(t *testing.T) {
	data := loadMinimalFixture(t)
	mem := &memPublisher{}
	h := NewHandler(testHandlerCfg(), slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), mem, nil, nil)

	msg := kafka.Message{
		Topic: "pravaha.github.raw.events", Partition: 0, Offset: 1,
		Value: data,
		Headers: []kafka.Header{
			{Key: "pravaha-github-archive-hour", Value: []byte("2026-12-12-9")},
		},
	}
	if err := h.Process(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(mem.events) != 1 {
		t.Fatalf("published %d events", len(mem.events))
	}
	if mem.events[0].SourceEventID != gharchive.SourceEventID("1234567890") {
		t.Fatalf("id %q", mem.events[0].SourceEventID)
	}
}

func TestHandlerSkipsCheckpointedOffset(t *testing.T) {
	store, err := parsercheckpoint.OpenFile(filepath.Join(t.TempDir(), "p.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save("t", 0, 5, "github:x"); err != nil {
		t.Fatal(err)
	}
	mem := &memPublisher{}
	h := NewHandler(testHandlerCfg(), slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), mem, store, nil)

	msg := kafka.Message{Topic: "t", Partition: 0, Offset: 5, Value: []byte(`{"id":"x"}`)}
	if err := h.Process(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if len(mem.events) != 0 {
		t.Fatalf("expected skip, published %d", len(mem.events))
	}
}
