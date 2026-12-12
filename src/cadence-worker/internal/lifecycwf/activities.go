package lifecycwf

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

// Activities talks to the spark-dev submit gateway.
type Activities struct {
	SubmitURL  string
	HDFSRoot   string
	HTTPClient *http.Client
}

// SubmitInput selects which lake job to run.
type SubmitInput struct {
	Kind  string `json:"kind"`
	Input Input  `json:"input"`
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

func (a *Activities) hdfsRoot(in Input) string {
	if strings.TrimSpace(in.HDFSRoot) != "" {
		return strings.TrimSpace(in.HDFSRoot)
	}
	if a != nil && strings.TrimSpace(a.HDFSRoot) != "" {
		return strings.TrimSpace(a.HDFSRoot)
	}
	return "/hdfs"
}

func (a *Activities) PlanCompact(ctx context.Context, in Input) (Result, error) {
	_ = ctx
	return PlanCompact(in)
}

func (a *Activities) PlanRetention(ctx context.Context, in Input) (Result, error) {
	_ = ctx
	return PlanRetention(in)
}

type submitResponse struct {
	ExitCode       int      `json:"exit_code"`
	IdempotentSkip bool     `json:"idempotent_skip"`
	Summary        []string `json:"summary"`
	Error          string   `json:"error"`
}

func (a *Activities) Submit(ctx context.Context, in SubmitInput) (JobResult, error) {
	jobID, err := jobIDFor(in.Kind)
	if err != nil {
		return JobResult{}, err
	}
	base := a.submitURL()
	if base == "" {
		return JobResult{}, fmt.Errorf("PRAVAHA_SPARK_SUBMIT_URL is required")
	}
	bodyMap := map[string]interface{}{
		"job_id":      jobID,
		"hdfs_root":   a.hdfsRoot(in.Input),
		"path_prefix": strings.Trim(strings.TrimSpace(in.Input.PathPrefix), "/"),
		"run_id":      strings.TrimSpace(in.Input.RunID),
	}
	if bodyMap["path_prefix"] == "" {
		bodyMap["path_prefix"] = "pravaha"
	}
	if in.Input.IngestDate != "" {
		bodyMap["ingest_date"] = strings.TrimSpace(in.Input.IngestDate)
	}
	if in.Input.Layer != "" {
		bodyMap["layer"] = strings.TrimSpace(in.Input.Layer)
	}
	if in.Input.Dataset != "" {
		bodyMap["dataset"] = strings.TrimSpace(in.Input.Dataset)
	}
	if in.Kind == "retention" {
		bodyMap["apply"] = in.Input.Apply
		max := in.Input.MaxFiles
		if max <= 0 {
			max = 32
		}
		bodyMap["max_files"] = max
	}
	rawBody, err := json.Marshal(bodyMap)
	if err != nil {
		return JobResult{}, err
	}
	stopHB := startHeartbeat(ctx)
	defer stopHB()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/spark-submit", bytes.NewReader(rawBody))
	if err != nil {
		return JobResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client().Do(req)
	if err != nil {
		return JobResult{}, fmt.Errorf("lifecycle submit: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return JobResult{}, err
	}
	var parsed submitResponse
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &parsed)
	}
	job := JobResult{
		JobID:          jobID,
		IdempotentSkip: parsed.IdempotentSkip || parseSkip(string(raw)),
		ExitCode:       parsed.ExitCode,
		Summary:        parsed.Summary,
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || parsed.ExitCode != 0 {
		msg := parsed.Error
		if msg == "" {
			msg = strings.TrimSpace(string(raw))
		}
		if msg == "" {
			msg = resp.Status
		}
		return job, fmt.Errorf("%s: http %d exit %d: %s", jobID, resp.StatusCode, parsed.ExitCode, truncate(msg, 500))
	}
	return job, nil
}

func jobIDFor(kind string) (string, error) {
	switch kind {
	case "compact-inventory":
		return JobInventory, nil
	case "compact-apply":
		return JobApply, nil
	case "retention":
		return JobRetain, nil
	default:
		return "", fmt.Errorf("unknown lifecycle submit kind %q", kind)
	}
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
					activity.RecordHeartbeat(ctx, "lifecycle-submit")
				}()
			}
		}
	}()
	return func() { close(done) }
}

func parseSkip(text string) bool {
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
