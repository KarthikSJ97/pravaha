package replaywf

import (
	"fmt"
	"strings"

	dataset "github.com/KarthikSJ97/pravaha/src/contracts/replay-dataset/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/replay"
)

// Plan validates run_id, loads the dataset, and resolves ADR 0013 isolation names.
func Plan(in Input) (Result, error) {
	runID := strings.TrimSpace(in.RunID)
	if err := replay.ValidateRunID(runID); err != nil {
		return Result{}, err
	}
	path := strings.TrimSpace(in.DatasetManifestPath)
	if path == "" {
		return Result{}, fmt.Errorf("dataset_manifest_path is required")
	}
	manifest, _, err := dataset.LoadManifest(path)
	if err != nil {
		return Result{}, fmt.Errorf("load dataset: %w", err)
	}
	raw, err := replay.RawReplicationTopic(runID)
	if err != nil {
		return Result{}, err
	}
	norm, err := replay.NormalizedEventsTopic(runID)
	if err != nil {
		return Result{}, err
	}
	hdfs, err := replay.HDFSRootPrefix(runID)
	if err != nil {
		return Result{}, err
	}
	return Result{
		RunID:           runID,
		DatasetID:       manifest.DatasetID,
		RawTopic:        raw,
		NormalizedTopic: norm,
		HDFSRootPrefix:  hdfs,
		UnitCount:       len(manifest.Units),
	}, nil
}
