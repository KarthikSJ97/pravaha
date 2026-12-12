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
	if !strings.Contains(body, `service="test"`) {
		t.Fatalf("body: %s", body)
	}
}

func TestInitCounterZeroExposed(t *testing.T) {
	reg := New("svc")
	reg.InitCounter("pravaha_quarantine_total")

	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), `pravaha_quarantine_total{service="svc"} 0`) {
		t.Fatalf("body: %s", rec.Body.String())
	}
}