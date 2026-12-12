package httpserver

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/KarthikSJ97/pravaha/src/internal/health"
	"github.com/KarthikSJ97/pravaha/src/internal/metrics"
)

// Server exposes health, readiness, and Prometheus metrics over HTTP.
type Server struct {
	addr   string
	log    *slog.Logger
	http   *http.Server
	metrics *metrics.Registry
}

func New(addr string, log *slog.Logger, healthHandler *health.Handler, m *metrics.Registry) *Server {
	mux := http.NewServeMux()
	healthHandler.Mount(mux)
	mux.Handle("GET /metrics", m.Handler())
	mux.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("pravaha platform skeleton\n"))
	})

	handler := instrument(m, mux)

	return &Server{
		addr:    addr,
		log:     log,
		metrics: m,
		http: &http.Server{
			Addr:              addr,
			Handler:           handler,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}
}

func (s *Server) ListenAndServe() error {
	s.log.Info("http listening", "addr", s.addr)
	if err := s.http.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.log.Info("http shutdown", "addr", s.addr)
	return s.http.Shutdown(ctx)
}

func instrument(m *metrics.Registry, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r)
		m.IncHTTP(r.Method, r.URL.Path, fmt.Sprintf("%d", rw.status))
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}