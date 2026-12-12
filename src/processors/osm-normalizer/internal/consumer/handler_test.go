package consumer

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	envelope "github.com/KarthikSJ97/pravaha/src/contracts/event-envelope/v1"
	normconfig "github.com/KarthikSJ97/pravaha/src/processors/osm-normalizer/internal/config"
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

func TestHandlerProcessFixture(t *testing.T) {
	path := filepath.Join("..", "osc", "testdata", "minimal.osc.xml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := normconfig.Config{
		MetricRawMessagesTotal:       "raw_total",
		MetricEventsPublishedTotal:     "events_total",
		MetricParseErrorsTotal:         "parse_errors",
		MetricPublishErrorsTotal:       "pub_errors",
	}
	mem := &memPublisher{}
	h := NewHandler(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), mem)

	msg := kafka.Message{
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