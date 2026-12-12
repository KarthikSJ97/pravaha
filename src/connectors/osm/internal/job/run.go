package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	osmconfig "github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/config"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/bootstrap"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/checkpoint"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/rawpublish"
	"github.com/KarthikSJ97/pravaha/src/connectors/osm/internal/snapshot"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// Run executes a one-shot connector job and returns (used by main before HTTP server).
func Run(ctx context.Context, cfg osmconfig.Config, log *slog.Logger, met *metrics.Registry) error {
	switch cfg.SnapshotJobMode {
	case "download":
		return runDownload(ctx, cfg, log, met)
	case "align":
		return runAlign(ctx, cfg, log, met)
	default:
		return fmt.Errorf("unsupported OSM_SNAPSHOT_JOB_MODE %q", cfg.SnapshotJobMode)
	}
}

func runDownload(ctx context.Context, cfg osmconfig.Config, log *slog.Logger, met *metrics.Registry) error {
	if err := cfg.SnapshotJobConfigOK(); err != nil {
		return err
	}
	var prior snapshot.Manifest
	if m, err := snapshot.ReadManifest(cfg.SnapshotManifestPath); err == nil {
		prior = m
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	dlTimeout := cfg.HTTPTimeout
	const minSnapshotDownloadTimeout = 2 * time.Hour
	if dlTimeout < minSnapshotDownloadTimeout {
		dlTimeout = minSnapshotDownloadTimeout
	}
	dl := snapshot.NewDownloader(dlTimeout, cfg.FetchMaxAttempts, cfg.FetchRetryBaseDelay)
	res, err := dl.Download(ctx, cfg.SnapshotSourceURL, cfg.SnapshotDataPath, cfg.SnapshotManifestPath,
		cfg.SnapshotGeographicScope, cfg.SnapshotSkipIfPresent, prior)
	if err != nil {
		met.IncCounter(cfg.MetricSnapshotDownloadErrorsTotal)
		return err
	}
	if res.Skipped {
		log.Info("snapshot download skipped; local file matches manifest checksum",
			"path", cfg.SnapshotDataPath,
			"sha256", res.Manifest.SHA256,
		)
	} else {
		met.IncCounter(cfg.MetricSnapshotDownloadTotal)
		met.SetGauge(cfg.MetricSnapshotDownloadBytes, float64(res.Manifest.SizeBytes))
		log.Info("snapshot downloaded",
			"path", cfg.SnapshotDataPath,
			"bytes", res.Manifest.SizeBytes,
			"sha256", res.Manifest.SHA256,
		)
	}

	if len(cfg.KafkaBrokers) > 0 {
		if err := publishSnapshotManifest(ctx, cfg, res.Manifest); err != nil {
			return err
		}
		log.Info("snapshot manifest published", "topic", cfg.SnapshotRawTopic)
	} else {
		log.Warn("kafka brokers not configured; snapshot manifest not published")
	}

	if cfg.BootstrapApplyOnDownload {
		return applyAlignment(ctx, cfg, log, met, res.Manifest)
	}
	return nil
}

func runAlign(ctx context.Context, cfg osmconfig.Config, log *slog.Logger, met *metrics.Registry) error {
	if err := cfg.BootstrapAlignConfigOK(); err != nil {
		return err
	}
	m, err := snapshot.ReadManifest(cfg.SnapshotManifestPath)
	if err != nil {
		return err
	}
	return applyAlignment(ctx, cfg, log, met, m)
}

func applyAlignment(_ context.Context, cfg osmconfig.Config, log *slog.Logger, met *metrics.Registry, m snapshot.Manifest) error {
	seq := *cfg.BootstrapReplicationSequence
	store, err := checkpoint.OpenFile(cfg.CheckpointPath)
	if err != nil {
		return err
	}
	last, err := bootstrap.ApplyCheckpoint(store, seq)
	if err != nil {
		return err
	}
	a := bootstrap.BuildAlignment(m, cfg.ReplicationBaseURL, seq, cfg.BootstrapReplicationStateTS, cfg.BootstrapVerified, cfg.BootstrapNotes)
	if err := bootstrap.WriteAlignment(cfg.BootstrapAlignmentPath, a); err != nil {
		return err
	}
	met.SetGauge(cfg.MetricBootstrapAligned, 1)
	log.Info("bootstrap alignment applied",
		"checkpoint_last", last,
		"replication_start", seq,
		"continuity_claim", a.ContinuityClaim,
		"alignment_path", cfg.BootstrapAlignmentPath,
	)
	return nil
}

func publishSnapshotManifest(ctx context.Context, cfg osmconfig.Config, m snapshot.Manifest) error {
	acks, err := osmconfig.ParseKafkaRequiredAcks(cfg.KafkaRequiredAcks)
	if err != nil {
		return err
	}
	pub, err := rawpublish.NewSnapshotPublisher(cfg, acks)
	if err != nil {
		return err
	}
	defer pub.Close()
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	prefix := m.SHA256
	if len(prefix) > 16 {
		prefix = prefix[:16]
	}
	unitID := fmt.Sprintf("osm:snapshot:manifest:%s", prefix)
	return pub.PublishManifest(ctx, unitID, body)
}