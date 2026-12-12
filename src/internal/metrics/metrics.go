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
	// key: method|path|status -> count
	httpCounts map[string]uint64
}

func New(service string) *Registry {
	return &Registry{
		service:    service,
		httpCounts: make(map[string]uint64),
	}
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