//go:build integration

package rawpublish

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/archivehour"
	"github.com/KarthikSJ97/pravaha/src/connectors/github/internal/checkpoint"
	githubconfig "github.com/KarthikSJ97/pravaha/src/connectors/github/internal/config"
	"github.com/KarthikSJ97/pravaha/src/internal/kafkatopics"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func TestKafkaPublishIntegration(t *testing.T) {
	brokers := os.Getenv("PRAVAHA_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("PRAVAHA_KAFKA_BROKERS not set")
	}
	githubconfig.SetTestEnv(t)
	t.Setenv("PRAVAHA_KAFKA_BROKERS", brokers)
	t.Setenv("PRAVAHA_GITHUB_RAW_EVENTS_TOPIC", kafkatopics.GitHubRawEvents)
	t.Setenv("PRAVAHA_GITHUB_KAFKA_CLIENT_ID", "github-connector-integration")

	cfg, err := githubconfig.Load()
	if err != nil {
		t.Fatal(err)
	}
	acks, err := githubconfig.ParseKafkaRequiredAcks(cfg.KafkaRequiredAcks)
	if err != nil {
		t.Fatal(err)
	}
	producer, err := NewKafkaProducer(cfg, acks)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	store, err := checkpoint.OpenFile(filepath.Join(t.TempDir(), "cp.json"))
	if err != nil {
		t.Fatal(err)
	}
	pub := NewPublisher(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("integration"), producer, store)

	hour := archivehour.CurrentUTC(time.Now().UTC())
	line := `{"id":"` + strconv.FormatInt(time.Now().UnixNano(), 10) + `","type":"WatchEvent"}`
	payload := gzipLine(t, line)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pub.Handle(ctx, hour, payload, 1); err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.Load()
	if err != nil || !ok || got.String() != hour.String() {
		t.Fatalf("checkpoint %q ok=%v err=%v", got.String(), ok, err)
	}
}

func gzipLine(t *testing.T, line string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write([]byte(line)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
