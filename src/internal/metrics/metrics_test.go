package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHandlerExposition(t *testing.T) {
	reg := New("test")
	reg.IncHTTP("GET", "/healthz", "200")

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, req)

	body := rec.Body.String()
	if !strings.Contains(body, `pravaha_http_requests_total`) {
		t.Fatalf("body: %s", body)
	}
	if !strings.Contains(body, `ingestion_mode="live"`) {
		t.Fatalf("body: %s", body)
	}
}

func TestInitCounterZeroExposed(t *testing.T) {
	reg := New("svc")
	reg.InitCounter("pravaha_quarantine_total")

	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), `pravaha_quarantine_total{service="svc",ingestion_mode="live"} 0`) {
		t.Fatalf("body: %s", rec.Body.String())
	}
}

func TestReplayLabels(t *testing.T) {
	reg := NewWithIngestion("osm-normalizer-replay", "replay", "dev-smoke-1")
	reg.IncCounter("pravaha_osm_normalizer_events_published_total")

	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, `ingestion_mode="replay"`) || !strings.Contains(body, `replay_run_id="dev-smoke-1"`) {
		t.Fatalf("body: %s", body)
	}
}

func TestSourceLabelOnPipeline(t *testing.T) {
	reg := NewWithPipeline("github-normalizer", SourceGitHub, "live", "")
	reg.SetGauge("pravaha_github_normalizer_worker_enabled", 1)

	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, `source="github"`) || !strings.Contains(body, `ingestion_mode="live"`) {
		t.Fatalf("body: %s", body)
	}
}