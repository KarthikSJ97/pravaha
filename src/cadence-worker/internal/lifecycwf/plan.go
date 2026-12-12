package lifecycwf

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	ingestDateRe = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	runIDRe      = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{1,62}[a-z0-9])?$`)
	datasetRe    = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
)

func PlanCompact(in Input) (Result, error) {
	base, err := planBase(in)
	if err != nil {
		return Result{}, err
	}
	layer := strings.TrimSpace(in.Layer)
	if layer == "" {
		layer = "all"
	}
	if layer != "all" && layer != "silver" && layer != "gold" {
		return Result{}, fmt.Errorf("layer %q must be all, silver, or gold", layer)
	}
	base.Layer = layer
	if in.Apply {
		if err := requirePartition(in); err != nil {
			return Result{}, err
		}
		base.Layer = strings.TrimSpace(in.Layer)
		base.Dataset = strings.TrimSpace(in.Dataset)
		base.IngestDate = strings.TrimSpace(in.IngestDate)
		base.Apply = true
	}
	return base, nil
}

func PlanRetention(in Input) (Result, error) {
	base, err := planBase(in)
	if err != nil {
		return Result{}, err
	}
	if err := requirePartition(in); err != nil {
		return Result{}, err
	}
	base.Layer = strings.TrimSpace(in.Layer)
	base.Dataset = strings.TrimSpace(in.Dataset)
	base.IngestDate = strings.TrimSpace(in.IngestDate)
	base.Apply = in.Apply
	return base, nil
}

func planBase(in Input) (Result, error) {
	runID := strings.TrimSpace(in.RunID)
	if len(runID) < 3 || len(runID) > 64 || !runIDRe.MatchString(runID) {
		return Result{}, fmt.Errorf("run_id %q: use 3-64 lowercase letters, digits, and hyphens", runID)
	}
	prefix := strings.Trim(strings.TrimSpace(in.PathPrefix), "/")
	if prefix == "" {
		prefix = "pravaha"
	}
	if strings.Contains(prefix, "..") || strings.HasPrefix(prefix, "/") {
		return Result{}, fmt.Errorf("path_prefix %q is invalid", in.PathPrefix)
	}
	return Result{RunID: runID, PathPrefix: prefix}, nil
}

func requirePartition(in Input) error {
	layer := strings.TrimSpace(in.Layer)
	if layer != "silver" && layer != "gold" {
		return fmt.Errorf("apply/retention requires layer silver or gold (not bronze)")
	}
	ds := strings.TrimSpace(in.Dataset)
	if !datasetRe.MatchString(ds) {
		return fmt.Errorf("dataset %q is invalid", in.Dataset)
	}
	if !ingestDateRe.MatchString(strings.TrimSpace(in.IngestDate)) {
		return fmt.Errorf("ingest_date %q must be YYYY-MM-DD", in.IngestDate)
	}
	return nil
}
