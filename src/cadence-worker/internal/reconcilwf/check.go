package reconcilwf

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	dqv1 "github.com/KarthikSJ97/pravaha/src/contracts/spark-etl-dq-report/v1"
	etlv1 "github.com/KarthikSJ97/pravaha/src/contracts/spark-etl-run/v1"
	"github.com/KarthikSJ97/pravaha/src/internal/lakepaths"
)

type sinkBatch struct {
	SchemaVersion int    `json:"schema_version"`
	BatchID       string `json:"batch_id"`
	RecordCount   uint64 `json:"record_count"`
	DataPath      string `json:"data_path"`
}

// Evaluate reads Spark DQ + ETL manifests (and sink batches for bronze→silver).
func Evaluate(hdfsRoot string, planned Result) (Result, error) {
	root := strings.TrimRight(strings.TrimSpace(hdfsRoot), "/")
	if root == "" {
		root = "/hdfs"
	}
	out := planned
	out.Jobs = make([]JobResult, 0, len(planned.Jobs))
	allPassed := true
	for _, job := range planned.Jobs {
		got, err := checkJob(root, planned, job)
		if err != nil {
			return Result{}, err
		}
		if !got.Passed {
			allPassed = false
		}
		out.Jobs = append(out.Jobs, got)
	}
	out.Passed = allPassed && len(out.Jobs) > 0
	return out, nil
}

func checkJob(hdfsRoot string, planned Result, job JobResult) (JobResult, error) {
	etlAbs := filepath.Join(hdfsRoot, filepath.FromSlash(job.ETLManifestPath))
	dqAbs := filepath.Join(hdfsRoot, filepath.FromSlash(job.DQReportPath))
	etl, err := etlv1.LoadFile(etlAbs)
	if err != nil {
		return JobResult{}, fmt.Errorf("load etl manifest %s: %w", job.ETLManifestPath, err)
	}
	dq, err := dqv1.LoadFile(dqAbs)
	if err != nil {
		return JobResult{}, fmt.Errorf("load dq report %s: %w", job.DQReportPath, err)
	}

	out := job
	out.SparkInputRecords = etl.Counts.InputRecords
	out.Checks = []Check{
		{
			Name:   "etl_status_committed",
			Passed: etl.Status == etlv1.StatusCommitted,
			Detail: fmt.Sprintf("status=%s", etl.Status),
		},
		{
			Name:   "dq_quality_passed",
			Passed: dq.Quality.Passed,
			Detail: fmt.Sprintf("quality.passed=%v checks=%d", dq.Quality.Passed, len(dq.Quality.Checks)),
		},
		{
			Name:   "counts_match",
			Passed: countsMatch(etl.Counts, dq.Counts),
			Detail: fmt.Sprintf("etl=%+v dq=%+v", etl.Counts, dq.Counts),
		},
		{
			Name: "count_reconcile",
			Passed: etl.Counts.Accepted+etl.Counts.Rejected+etl.Counts.Quarantined ==
				etl.Counts.InputRecords,
			Detail: fmt.Sprintf("accepted+rejected+quarantined=%d input=%d",
				etl.Counts.Accepted+etl.Counts.Rejected+etl.Counts.Quarantined,
				etl.Counts.InputRecords),
		},
		{
			Name: "identity_match",
			Passed: etl.JobID == job.JobID && etl.RunID == planned.RunID &&
				dq.JobID == job.JobID && dq.RunID == planned.RunID &&
				dq.ETLManifestPath == job.ETLManifestPath &&
				(dq.IngestDate == "" || dq.IngestDate == planned.IngestDate),
			Detail: fmt.Sprintf("job_id=%s run_id=%s ingest_date=%s", etl.JobID, etl.RunID, dq.IngestDate),
		},
	}

	if job.JobID == JobBronzeToSilver {
		if len(etl.Input.BatchIDs) == 0 {
			out.Checks = append(out.Checks, Check{
				Name:   "sink_input_match",
				Passed: false,
				Detail: "etl input.batch_ids is empty",
			})
		} else {
			sinkSum, n, err := sumSinkRecords(hdfsRoot, planned.PathPrefix, etl.Input.BatchIDs)
			if err != nil {
				return JobResult{}, fmt.Errorf("sink manifests: %w", err)
			}
			out.SinkRecordCount = sinkSum
			ok := n == len(etl.Input.BatchIDs) && sinkSum == etl.Counts.InputRecords
			out.Checks = append(out.Checks, Check{
				Name:   "sink_input_match",
				Passed: ok,
				Detail: fmt.Sprintf("sink_batches=%d/%d sink_records=%d spark_input=%d",
					n, len(etl.Input.BatchIDs), sinkSum, etl.Counts.InputRecords),
			})
		}
	}

	out.Passed = true
	for _, c := range out.Checks {
		if !c.Passed {
			out.Passed = false
			break
		}
	}
	return out, nil
}

func countsMatch(e etlv1.Counts, d dqv1.Counts) bool {
	return e.InputRecords == d.InputRecords &&
		e.Accepted == d.Accepted &&
		e.Rejected == d.Rejected &&
		e.Quarantined == d.Quarantined
}

func sumSinkRecords(hdfsRoot, pathPrefix string, batchIDs []string) (uint64, int, error) {
	var sum uint64
	n := 0
	for _, id := range batchIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		rel := lakepaths.BronzeNormalizedOSMManifestPath(pathPrefix, id)
		abs := filepath.Join(hdfsRoot, filepath.FromSlash(rel))
		raw, err := os.ReadFile(abs)
		if err != nil {
			return sum, n, fmt.Errorf("%s: %w", rel, err)
		}
		var b sinkBatch
		if err := json.Unmarshal(raw, &b); err != nil {
			return sum, n, fmt.Errorf("%s: %w", rel, err)
		}
		if b.BatchID != "" && b.BatchID != id {
			return sum, n, fmt.Errorf("%s: batch_id %q != %q", rel, b.BatchID, id)
		}
		sum += b.RecordCount
		n++
	}
	return sum, n, nil
}
