package health

import (
	"encoding/json"
	"net/http"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Server registers HTTP health probes (/healthz, /readyz) and Prometheus/Grafana (/metrics).
type Server struct {
	core *Core
}

func NewServer(core *Core) *Server {
	return &Server{core: core}
}

// RegisterRoutes mounts liveness, readiness, and Prometheus metrics routes on mux.
func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", s.Liveness)
	mux.HandleFunc("GET /readyz", s.Readiness)
	mux.Handle("GET /metrics", promhttp.Handler())
}

func (s *Server) Liveness(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) Readiness(w http.ResponseWriter, r *http.Request) {
	report, ok := s.core.CheckReadiness(r.Context())
	w.Header().Set("Content-Type", "application/json")
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	_ = json.NewEncoder(w).Encode(report)
}
