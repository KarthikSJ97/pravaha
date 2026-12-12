package runner

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	dataset "github.com/KarthikSJ97/pravaha/src/contracts/replay-dataset/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
	runnerconfig "github.com/KarthikSJ97/pravaha/src/replay-runner/internal/config"
	"github.com/KarthikSJ97/pravaha/src/replay-runner/internal/publish"
)

type Runner struct {
	cfg runnerconfig.Config
	log *slog.Logger
	met *metrics.Registry
}

func New(cfg runnerconfig.Config, log *slog.Logger, met *metrics.Registry) *Runner {
	return &Runner{cfg: cfg, log: log, met: met}
}

func (r *Runner) Run(ctx context.Context) {
	r.met.SetGauge(r.cfg.WorkerEnabledMetric, boolToGauge(r.cfg.WorkerEnabled))
	if !r.cfg.WorkerEnabled {
		r.log.Info("replay runner worker disabled")
		<-ctx.Done()
		return
	}

	manifest, root, err := dataset.LoadManifest(r.cfg.DatasetManifest)
	if err != nil {
		r.log.Error("load dataset", "error", err)
		<-ctx.Done()
		return
	}
	src, err := manifest.DataSource()
	if err != nil {
		r.log.Error("dataset source", "error", err)
		<-ctx.Done()
		return
	}
	topic, err := replay.RawTopicForSource(src, r.cfg.RunID, true)
	if err != nil {
		r.log.Error("replay topic", "error", err)
		<-ctx.Done()
		return
	}
	acks, err := runnerconfig.ParseKafkaRequiredAcks(r.cfg.KafkaRequiredAcks)
	if err != nil {
		r.log.Error("kafka acks", "error", err)
		<-ctx.Done()
		return
	}
	if err := publish.EnsureTopic(r.cfg.KafkaBrokers, topic, r.cfg.TopicPartitions, r.cfg.ReplicationFactor); err != nil {
		r.log.Error("create replay topic", "error", err, "topic", topic)
		<-ctx.Done()
		return
	}
	pub, err := publish.NewKafka(r.cfg, topic, acks)
	if err != nil {
		r.log.Error("kafka publisher", "error", err)
		<-ctx.Done()
		return
	}
	defer func() {
		_ = pub.Close()
	}()

	interval := pacingInterval(r.cfg.MessagesPerSecond, r.cfg.SpeedMultiplier)
	r.log.Info("replay run started",
		"run_id", r.cfg.RunID,
		"source", src,
		"topic", topic,
		"units", len(manifest.Units),
		"msgs_per_sec", r.cfg.MessagesPerSecond,
		"speed_multiplier", r.cfg.SpeedMultiplier,
		"interval", interval.String(),
	)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for i, unit := range manifest.Units {
		if ctx.Err() != nil {
			return
		}
		if i > 0 {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
		path := filepath.Join(root, filepath.FromSlash(unit.RelativePath))
		payload, err := os.ReadFile(path)
		if err != nil {
			r.met.IncCounter(r.cfg.MetricPublishErrorsTotal)
			r.log.Error("read unit payload", "error", err, "path", path)
			continue
		}
		if err := pub.PublishUnit(ctx, src, unit, payload); err != nil {
			r.met.IncCounter(r.cfg.MetricPublishErrorsTotal)
			r.log.Error("publish unit", "error", err, "sequence", unit.Sequence)
			continue
		}
		r.met.IncCounter(r.cfg.MetricMessagesPublished)
		r.log.Info("replay unit published",
			"sequence", unit.Sequence,
			"bytes", len(payload),
			"topic", topic,
		)
	}

	r.log.Info("replay run completed", "run_id", r.cfg.RunID, "topic", topic)
}

func pacingInterval(msgsPerSec, speedMultiplier float64) time.Duration {
	if msgsPerSec <= 0 || speedMultiplier <= 0 {
		return time.Second
	}
	sec := 1.0 / (msgsPerSec * speedMultiplier)
	return time.Duration(float64(time.Second) * sec)
}

func boolToGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}