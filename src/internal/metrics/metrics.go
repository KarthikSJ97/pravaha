package metrics

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
)

const (
	// SourceOSM and SourceGitHub are bounded Prometheus source label values (Phase 7).
	SourceOSM    = "osm"
	SourceGitHub = "github"
)

// Registry exposes Prometheus text exposition format with bounded-cardinality labels.
type Registry struct {
	service        string
	dataSource     string
	ingestionMode  string
	replayRunID    string
	mu             sync.Mutex
	httpCounts     map[string]uint64
	gauges         map[string]float64
	counters       map[string]uint64
}

// New returns a registry with ingestion_mode=live (live connector / default tests).
func New(service string) *Registry {
	return NewWithIngestion(service, "live", "")
}

// NewWithIngestion attaches ingestion_mode labels without a source dimension (replay-runner).
// replayRunID is omitted from exposition when empty.
func NewWithIngestion(service, ingestionMode, replayRunID string) *Registry {
	return NewWithPipeline(service, "", ingestionMode, replayRunID)
}

// NewWithPipeline attaches service, optional source, ingestion_mode, and replay_run_id labels.
func NewWithPipeline(service, source, ingestionMode, replayRunID string) *Registry {
	if ingestionMode == "" {
		ingestionMode = "live"
	}
	return &Registry{
		service:       service,
		dataSource:    strings.TrimSpace(source),
		ingestionMode: ingestionMode,
		replayRunID:   strings.TrimSpace(replayRunID),
		httpCounts:    make(map[string]uint64),
		gauges:        make(map[string]float64),
		counters:      make(map[string]uint64),
	}
}

func (r *Registry) labelSet() string {
	b := fmt.Sprintf(`service=%q`, r.service)
	if r.dataSource != "" {
		b += fmt.Sprintf(`,source=%q`, r.dataSource)
	}
	b += fmt.Sprintf(`,ingestion_mode=%q`, r.ingestionMode)
	if r.replayRunID != "" {
		b += fmt.Sprintf(`,replay_run_id=%q`, r.replayRunID)
	}
	return b
}

// SetGauge records a gauge with bounded labels (name must be a fixed metric name).
func (r *Registry) SetGauge(name string, value float64) {
	r.mu.Lock()
	r.gauges[name] = value
	r.mu.Unlock()
}

// IncCounter increments a counter metric (bounded name from configuration).
func (r *Registry) IncCounter(name string) {
	r.mu.Lock()
	r.counters[name]++
	r.mu.Unlock()
}

// InitCounter registers a counter at zero so /metrics exposes it before the first increment.
func (r *Registry) InitCounter(name string) {
	if name == "" {
		return
	}
	r.mu.Lock()
	if _, ok := r.counters[name]; !ok {
		r.counters[name] = 0
	}
	r.mu.Unlock()
}

func (r *Registry) IncHTTP(method, path, status string) {
	key := method + "|" + path + "|" + status
	r.mu.Lock()
	r.httpCounts[key]++
	r.mu.Unlock()
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		r.mu.Lock()
		defer r.mu.Unlock()
		labels := r.labelSet()
		for name, val := range r.gauges {
			_, _ = fmt.Fprintf(w, "%s{%s} %g\n", name, labels, val)
		}
		for name, count := range r.counters {
			_, _ = fmt.Fprintf(w, "%s{%s} %d\n", name, labels, count)
		}
		for key, count := range r.httpCounts {
			parts := strings.SplitN(key, "|", 3)
			if len(parts) != 3 {
				continue
			}
			_, _ = fmt.Fprintf(w,
				"pravaha_http_requests_total{%s,method=%q,path=%q,status=%q} %d\n",
				labels, parts[0], parts[1], parts[2], count,
			)
		}
	})
}