package metrics

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
)

// Registry exposes Prometheus text exposition format with bounded-cardinality labels.
type Registry struct {
	service string
	mu      sync.Mutex
	httpCounts map[string]uint64
	gauges     map[string]float64
	counters   map[string]uint64
}

func New(service string) *Registry {
	return &Registry{
		service:    service,
		httpCounts: make(map[string]uint64),
		gauges:     make(map[string]float64),
		counters:   make(map[string]uint64),
	}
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
		for name, val := range r.gauges {
			_, _ = fmt.Fprintf(w, "%s{service=%q} %g\n", name, r.service, val)
		}
		for name, count := range r.counters {
			_, _ = fmt.Fprintf(w, "%s{service=%q} %d\n", name, r.service, count)
		}
		for key, count := range r.httpCounts {
			parts := strings.SplitN(key, "|", 3)
			if len(parts) != 3 {
				continue
			}
			_, _ = fmt.Fprintf(w,
				"pravaha_http_requests_total{service=%q,method=%q,path=%q,status=%q} %d\n",
				r.service, parts[0], parts[1], parts[2], count,
			)
		}
	})
}