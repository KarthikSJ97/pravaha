package reconcilwf

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/KarthikSJ97/pravaha/src/internal/lakepaths"
)

var (
	ingestDateRe = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	runIDRe      = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{1,62}[a-z0-9])?$`)
)

func errUnknownJob(jobID string) error {
	return fmt.Errorf("unknown spark job_id %q (want %s or %s)", jobID, JobBronzeToSilver, JobSilverToGold)
}

// Plan validates input and resolves ETL/DQ paths (no lake I/O).
func Plan(in Input) (Result, error) {
	runID := strings.TrimSpace(in.RunID)
	if len(runID) < 3 || len(runID) > 64 || !runIDRe.MatchString(runID) {
		return Result{}, fmt.Errorf("run_id %q: use 3-64 lowercase letters, digits, and hyphens", runID)
	}
	ingest := strings.TrimSpace(in.IngestDate)
	if !ingestDateRe.MatchString(ingest) {
		return Result{}, fmt.Errorf("ingest_date %q must be YYYY-MM-DD", ingest)
	}
	prefix := strings.Trim(strings.TrimSpace(in.PathPrefix), "/")
	if prefix == "" {
		prefix = "pravaha"
	}
	if strings.Contains(prefix, "..") || strings.HasPrefix(prefix, "/") {
		return Result{}, fmt.Errorf("path_prefix %q is invalid", in.PathPrefix)
	}
	jobs, err := normalizeJobs(in.Jobs)
	if err != nil {
		return Result{}, err
	}
	out := Result{
		RunID:      runID,
		IngestDate: ingest,
		PathPrefix: prefix,
		Jobs:       make([]JobResult, 0, len(jobs)),
	}
	for _, jobID := range jobs {
		out.Jobs = append(out.Jobs, JobResult{
			JobID:           jobID,
			ETLManifestPath: lakepaths.SparkETLRunManifestPath(prefix, jobID, runID),
			DQReportPath:    lakepaths.SparkETLQualityReportPath(prefix, jobID, runID),
		})
	}
	return out, nil
}

func normalizeJobs(jobs []string) ([]string, error) {
	if len(jobs) == 0 {
		return []string{JobBronzeToSilver, JobSilverToGold}, nil
	}
	seen := make(map[string]bool, len(jobs))
	for _, j := range jobs {
		j = strings.TrimSpace(j)
		if j != JobBronzeToSilver && j != JobSilverToGold {
			return nil, errUnknownJob(j)
		}
		seen[j] = true
	}
	var out []string
	for _, j := range []string{JobBronzeToSilver, JobSilverToGold} {
		if seen[j] {
			out = append(out, j)
		}
	}
	return out, nil
}
