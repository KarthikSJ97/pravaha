package sparkwf

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"go.uber.org/cadence/activity"
)

// Activities holds the spark-dev submit gateway URL (injected by the worker).
type Activities struct {
	SubmitURL  string
	HDFSRoot   string
	HTTPClient *http.Client
}

func (a *Activities) client() *http.Client {
	if a != nil && a.HTTPClient != nil {
		return a.HTTPClient
	}
	return http.DefaultClient
}

func (a *Activities) submitURL() string {
	if a == nil {
		return ""
	}
	return strings.TrimRight(strings.TrimSpace(a.SubmitURL), "/")
}

func (a *Activities) hdfsRoot(in SubmitInput) string {
	if strings.TrimSpace(in.HDFSRoot) != "" {
		return strings.TrimSpace(in.HDFSRoot)
	}
	if a != nil && strings.TrimSpace(a.HDFSRoot) != "" {
		return strings.TrimSpace(a.HDFSRoot)
	}
	return "/hdfs"
}

// Plan is SparkPlan.
func (a *Activities) Plan(ctx context.Context, in Input) (Result, error) {
	_ = ctx
	return Plan(in)
}

type submitResponse struct {
	ExitCode       int      `json:"exit_code"`
	IdempotentSkip bool     `json:"idempotent_skip"`
	Summary        []string `json:"summary"`
	Error          string   `json:"error"`
}

// Submit is SparkSubmit: POST to spark-dev, which runs spark-submit.
func (a *Activities) Submit(ctx context.Context, in SubmitInput) (JobResult, error) {
	planned, err := Plan(Input{
		RunID:      in.RunID,
		IngestDate: in.IngestDate,
		PathPrefix: in.PathPrefix,
		Jobs:       []string{in.JobID},
		HDFSRoot:   in.HDFSRoot,
	})
	if err != nil {
		return JobResult{}, err
	}
	if len(planned.Jobs) != 1 {
		return JobResult{}, fmt.Errorf("expected one job, got %d", len(planned.Jobs))
	}
	job := planned.Jobs[0]
	base := a.submitURL()
	if base == "" {
		return JobResult{}, fmt.Errorf("PRAVAHA_SPARK_SUBMIT_URL is required for SparkSubmit")
	}

	body, err := json.Marshal(map[string]string{
		"job_id":      job.JobID,
		"hdfs_root":   a.hdfsRoot(in),
		"path_prefix": planned.PathPrefix,
		"ingest_date": planned.IngestDate,
		"run_id":      planned.RunID,
	})
	if err != nil {
		return JobResult{}, err
	}

	stopHB := startHeartbeat(ctx)
	defer stopHB()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/spark-submit", bytes.NewReader(body))
	if err != nil {
		return JobResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client().Do(req)
	if err != nil {
		return JobResult{}, fmt.Errorf("spark submit: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return JobResult{}, fmt.Errorf("read spark submit response: %w", err)
	}
	var parsed submitResponse
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &parsed)
	}
	job.IdempotentSkip = parsed.IdempotentSkip || parseIdempotentSkip(string(raw))
	job.ExitCode = parsed.ExitCode
	job.Summary = parsed.Summary
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || parsed.ExitCode != 0 {
		msg := parsed.Error
		if msg == "" {
			msg = strings.TrimSpace(string(raw))
		}
		if msg == "" {
			msg = resp.Status
		}
		return job, fmt.Errorf("spark-submit %s: http %d exit %d: %s", job.JobID, resp.StatusCode, parsed.ExitCode, truncate(msg, 500))
	}
	return job, nil
}

func startHeartbeat(ctx context.Context) func() {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(20 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				func() {
					defer func() { _ = recover() }()
					activity.RecordHeartbeat(ctx, "spark-submit")
				}()
			}
		}
	}()
	return func() { close(done) }
}

func parseIdempotentSkip(text string) bool {
	for _, line := range strings.Split(text, "\n") {
		if strings.TrimSpace(line) == "idempotent_skip=true" {
			return true
		}
	}
	return false
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
