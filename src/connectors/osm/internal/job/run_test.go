package job

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/snapshot"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

func TestDownloadJobWritesManifest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("pbf-chunk"))
	}))
	defer srv.Close()

	dir := t.TempDir()
	osmconfig.SetTestEnv(t)
	cfg, err := osmconfig.Load()
	if err != nil {
		t.Fatal(err)
	}
	cfg.SnapshotJobMode = "download"
	cfg.SnapshotSourceURL = srv.URL
	cfg.SnapshotDataPath = filepath.Join(dir, "karnataka.osm.pbf")
	cfg.SnapshotManifestPath = filepath.Join(dir, "manifest.json")
	cfg.SnapshotGeographicScope = "Karnataka, IN"

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := Run(context.Background(), cfg, log, metrics.New("test")); err != nil {
		t.Fatal(err)
	}
	if _, err := snapshot.ReadManifest(cfg.SnapshotManifestPath); err != nil {
		t.Fatal(err)
	}
}

func TestAlignJobSeedsCheckpoint(t *testing.T) {
	dir := t.TempDir()
	osmconfig.SetTestEnv(t)
	cfg, err := osmconfig.Load()
	if err != nil {
		t.Fatal(err)
	}
	cfg.SnapshotManifestPath = filepath.Join(dir, "manifest.json")
	cfg.SnapshotDataPath = filepath.Join(dir, "karnataka.osm.pbf")
	cfg.CheckpointPath = filepath.Join(dir, "checkpoint.json")
	cfg.BootstrapAlignmentPath = filepath.Join(dir, "alignment.json")
	seq := int64(500)
	cfg.BootstrapReplicationSequence = &seq
	cfg.SnapshotJobMode = "align"

	m := snapshot.NewManifest("Karnataka", "http://x", cfg.SnapshotDataPath, "abc", 3, time.Now())
	if err := snapshot.WriteManifest(cfg.SnapshotManifestPath, m); err != nil {
		t.Fatal(err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	met := metrics.New("test")
	if err := Run(context.Background(), cfg, log, met); err != nil {
		t.Fatal(err)
	}
	if err := Run(context.Background(), cfg, log, met); err != nil {
		t.Fatal(err)
	}
}