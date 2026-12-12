package rawpublish

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/checkpoint"
	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

type mockProducer struct {
	events [][]byte
}

func (m *mockProducer) PublishEvent(_ context.Context, _ archivehour.Hour, eventLine []byte) error {
	line := make([]byte, len(eventLine))
	copy(line, eventLine)
	m.events = append(m.events, line)
	return nil
}

func (m *mockProducer) Close() error { return nil }

func gzipLines(t *testing.T, lines ...string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, line := range lines {
		if _, err := zw.Write([]byte(line)); err != nil {
			t.Fatal(err)
		}
		if _, err := zw.Write([]byte("\n")); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestPublisherPublishesThenCheckpoints(t *testing.T) {
	githubconfig.SetTestEnv(t)
	cfg, err := githubconfig.Load()
	if err != nil {
		t.Fatal(err)
	}
	store, err := checkpoint.OpenFile(filepath.Join(t.TempDir(), "cp.json"))
	if err != nil {
		t.Fatal(err)
	}
	mp := &mockProducer{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pub := NewPublisher(cfg, log, metrics.New("test"), mp, store)

	hour, err := archivehour.Parse("2026-12-12-9")
	if err != nil {
		t.Fatal(err)
	}
	payload := gzipLines(t, `{"id":"1"}`, `{"id":"2"}`)
	if err := pub.Handle(context.Background(), hour, payload, 2); err != nil {
		t.Fatal(err)
	}
	if len(mp.events) != 2 {
		t.Fatalf("events: %d", len(mp.events))
	}
	got, ok, err := store.Load()
	if err != nil || !ok || got.String() != hour.String() {
		t.Fatalf("checkpoint %q ok=%v err=%v", got.String(), ok, err)
	}
}
