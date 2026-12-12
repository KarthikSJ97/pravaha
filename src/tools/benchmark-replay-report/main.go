// benchmark-replay-report writes a benchmark-run manifest and collects replay metrics into a report.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	benchrun "github.com/KarthikSJ97/pravaha/src/contracts/benchmark-run/v1"
	report "github.com/KarthikSJ97/pravaha/src/contracts/benchmark-report/v1"
	dataset "github.com/KarthikSJ97/pravaha/src/contracts/replay-dataset/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/promtext"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
)

func main() {
	runID := flag.String("run-id", "", "replay run_id (required)")
	source := flag.String("source", "osm", "data source: osm or github")
	datasetPath := flag.String("dataset-manifest", "", "replay dataset manifest path")
	runManifestPath := flag.String("run-manifest", "", "benchmark-run manifest path")
	reportOut := flag.String("report-out", "", "benchmark report JSON path (required)")
	ensureManifest := flag.Bool("ensure-run-manifest", true, "write benchmark-run manifest if missing")
	runnerURL := flag.String("runner-metrics", "http://127.0.0.1:18085/metrics", "replay-runner /metrics URL")
	normalizerURL := flag.String("normalizer-metrics", "http://127.0.0.1:18093/metrics", "osm-normalizer-replay /metrics URL")
	sinkURL := flag.String("sink-metrics", "http://127.0.0.1:18086/metrics", "osm-hdfs-sink-replay /metrics URL")
	scenarioID := flag.String("scenario", "", "scenario profile id (baseline, burst, recovery)")
	replayMPS := flag.Float64("replay-mps", 0, "replay messages per second (report metadata)")
	replayMult := flag.Float64("replay-speed-multiplier", 0, "replay speed multiplier (report metadata)")
	recoveryPaused := flag.String("recovery-paused-service", "", "recovery scenario: paused service name")
	recoveryPublishPaused := flag.Bool("recovery-publish-while-paused", false, "recovery scenario: published while paused")
	flag.Parse()

	if *runID == "" || *reportOut == "" {
		fmt.Fprintln(os.Stderr, "run-id and report-out are required")
		os.Exit(2)
	}
	src, err := replay.NormalizeSource(*source)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *datasetPath == "" {
		switch src {
		case replay.SourceGitHub:
			*datasetPath = filepath.Join("benchmarks", "datasets", "github", "dev-smoke-1", "manifest.json")
		default:
			*datasetPath = filepath.Join("benchmarks", "datasets", "osm", *runID, "manifest.json")
		}
	}
	if *runManifestPath == "" {
		switch src {
		case replay.SourceGitHub:
			*runManifestPath = filepath.Join("benchmarks", "runs", "github-"+*runID+".manifest.json")
		default:
			*runManifestPath = filepath.Join("benchmarks", "runs", *runID+".manifest.json")
		}
	}
	if src == replay.SourceGitHub {
		if *normalizerURL == "http://127.0.0.1:18093/metrics" {
			*normalizerURL = "http://127.0.0.1:18097/metrics"
		}
		if *sinkURL == "http://127.0.0.1:18086/metrics" {
			*sinkURL = "http://127.0.0.1:18098/metrics"
		}
	}

	ds, _, err := dataset.LoadManifest(*datasetPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dataset:", err)
		os.Exit(1)
	}
	datasetRef := filepath.ToSlash(*datasetPath)

	if *ensureManifest {
		if err := ensureRunManifest(*runManifestPath, *runID, datasetRef, src); err != nil {
			fmt.Fprintln(os.Stderr, "run manifest:", err)
			os.Exit(1)
		}
	}

	runManifest, err := readRunManifest(*runManifestPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	replayLabels := map[string]string{
		"ingestion_mode": "replay",
		"replay_run_id":  *runID,
	}
	metricsSnap, err := collectMetrics(src, *runnerURL, *normalizerURL, *sinkURL, replayLabels)
	if err != nil {
		fmt.Fprintln(os.Stderr, "metrics:", err)
		os.Exit(1)
	}

	rep := report.Report{
		SchemaVersion: 1,
		GeneratedAt:   time.Now().UTC(),
		Run: report.RunRef{
			RunID:           runManifest.RunID,
			Mode:            string(runManifest.Mode),
			Source:          runManifest.Source,
			ManifestPath:    filepath.ToSlash(*runManifestPath),
			RawTopic:        runManifest.RawTopic,
			NormalizedTopic: runManifest.NormalizedTopic,
			HDFSRootPrefix:  runManifest.HDFSRootPrefix,
		},
		Dataset: report.DatasetSummary{
			Ref:       datasetRef,
			UnitCount: len(ds.Units),
		},
		Metrics:        metricsSnap,
		Reconciliation: report.BuildReconciliation(len(ds.Units), metricsSnap),
		Environment: map[string]string{
			"runner_metrics_url":     *runnerURL,
			"normalizer_metrics_url": *normalizerURL,
			"sink_metrics_url":       *sinkURL,
		},
		Scenario: *scenarioID,
	}
	if *replayMPS > 0 && *replayMult > 0 {
		rep.ReplayTuning = &report.ReplayTuning{
			MessagesPerSecond: *replayMPS,
			SpeedMultiplier:   *replayMult,
		}
	}
	if *recoveryPaused != "" {
		rep.Recovery = &report.RecoveryOutcome{
			PausedService:      *recoveryPaused,
			PublishWhilePaused: *recoveryPublishPaused,
			BacklogDrained:     rep.Reconciliation.PipelineComplete,
			Notes:              "backlog_drained mirrors reconciliation.pipeline_complete at report time.",
		}
	}

	if err := report.WriteFile(*reportOut, rep); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(*reportOut)
}

func ensureRunManifest(path, runID, datasetRef, source string) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	m, err := benchrun.NewManifestForSource(runID, benchrun.ModeReplay, datasetRef, source)
	if err != nil {
		return err
	}
	return benchrun.WriteFile(path, m)
}

func readRunManifest(path string) (benchrun.Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return benchrun.Manifest{}, err
	}
	var m benchrun.Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return benchrun.Manifest{}, err
	}
	if err := m.Validate(); err != nil {
		return benchrun.Manifest{}, err
	}
	return m, nil
}

func collectMetrics(source, runnerURL, normalizerURL, sinkURL string, replayLabels map[string]string) (report.MetricsSnapshot, error) {
	var snap report.MetricsSnapshot
	runner, err := fetchSamples(runnerURL)
	if err != nil {
		return snap, fmt.Errorf("runner: %w", err)
	}
	norm, err := fetchSamples(normalizerURL)
	if err != nil {
		return snap, fmt.Errorf("normalizer: %w", err)
	}
	sink, err := fetchSamples(sinkURL)
	if err != nil {
		return snap, fmt.Errorf("sink: %w", err)
	}

	snap.RunnerMessagesPublished = u64(counter(runner, "pravaha_replay_runner_messages_published_total", replayLabels))
	snap.RunnerPublishErrors = u64(counter(runner, "pravaha_replay_runner_publish_errors_total", replayLabels))

	switch source {
	case replay.SourceGitHub:
		snap.NormalizerRawMessages = u64(counter(norm, "pravaha_github_normalizer_raw_messages_total", replayLabels))
		snap.NormalizerEventsPublished = u64(counter(norm, "pravaha_github_normalizer_events_published_total", replayLabels))
		snap.NormalizerParseErrors = u64(counter(norm, "pravaha_github_normalizer_parse_errors_total", replayLabels))
		snap.NormalizerQuarantine = u64(counter(norm, "pravaha_github_normalizer_quarantine_total", replayLabels))
		snap.HDFSBatchesCommitted = u64(counter(sink, "pravaha_github_hdfs_sink_normalized_batches_committed_total", replayLabels))
		snap.HDFSRecordsCommitted = u64(counter(sink, "pravaha_github_hdfs_sink_normalized_records_committed_total", replayLabels))
		snap.HDFSLandErrors = u64(counter(sink, "pravaha_github_hdfs_sink_normalized_land_errors_total", replayLabels))
		snap.HDFSQuarantine = u64(counter(sink, "pravaha_github_hdfs_sink_normalized_quarantine_total", replayLabels))
	default:
		snap.NormalizerRawMessages = u64(counter(norm, "pravaha_osm_normalizer_raw_messages_total", replayLabels))
		snap.NormalizerEventsPublished = u64(counter(norm, "pravaha_osm_normalizer_events_published_total", replayLabels))
		snap.NormalizerParseErrors = u64(counter(norm, "pravaha_osm_normalizer_parse_errors_total", replayLabels))
		snap.NormalizerQuarantine = u64(counter(norm, "pravaha_osm_normalizer_quarantine_total", replayLabels))
		snap.HDFSBatchesCommitted = u64(counter(sink, "pravaha_osm_hdfs_sink_batches_committed_total", replayLabels))
		snap.HDFSRecordsCommitted = u64(counter(sink, "pravaha_osm_hdfs_sink_records_committed_total", replayLabels))
		snap.HDFSLandErrors = u64(counter(sink, "pravaha_osm_hdfs_sink_land_errors_total", replayLabels))
		snap.HDFSQuarantine = u64(counter(sink, "pravaha_osm_hdfs_sink_quarantine_total", replayLabels))
	}
	return snap, nil
}

func counter(samples []promtext.Sample, name string, labels map[string]string) float64 {
	v, ok := promtext.CounterValue(samples, name, labels)
	if !ok {
		return 0
	}
	return v
}

func u64(v float64) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func fetchSamples(url string) ([]promtext.Sample, error) {
	resp, err := http.Get(url) //nolint:noctx // CLI snapshot tool
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d from %s", resp.StatusCode, url)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return promtext.Parse(body)
}