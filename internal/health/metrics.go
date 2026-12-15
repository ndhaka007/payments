package health

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics holds Prometheus collectors scraped by Prometheus / visualized in Grafana.
type Metrics struct {
	GRPCRequestsTotal         *prometheus.CounterVec
	GRPCRequestDuration       *prometheus.HistogramVec
	PaymentsTotal             *prometheus.CounterVec
	RailRequestsTotal         *prometheus.CounterVec
	LedgerInvariantViolations *prometheus.GaugeVec
}

var (
	metricsOnce     sync.Once
	defaultMetrics  *Metrics
)

// DefaultMetrics returns the singleton Prometheus metrics collectors.
func DefaultMetrics() *Metrics {
	metricsOnce.Do(func() {
		defaultMetrics = &Metrics{
			GRPCRequestsTotal: promauto.NewCounterVec(prometheus.CounterOpts{
				Namespace: "payments",
				Name:      "grpc_requests_total",
				Help:      "Total gRPC requests processed by method and status code.",
			}, []string{"method", "code"}),

			GRPCRequestDuration: promauto.NewHistogramVec(prometheus.HistogramOpts{
				Namespace: "payments",
				Name:      "grpc_request_duration_seconds",
				Help:      "Histogram of gRPC request latency in seconds.",
				Buckets:   prometheus.DefBuckets,
			}, []string{"method"}),

			PaymentsTotal: promauto.NewCounterVec(prometheus.CounterOpts{
				Namespace: "payments",
				Name:      "transactions_total",
				Help:      "Total payments processed by status, source_asset, and dest_asset.",
			}, []string{"status", "source_asset", "dest_asset"}),

			RailRequestsTotal: promauto.NewCounterVec(prometheus.CounterOpts{
				Namespace: "payments",
				Name:      "rail_requests_total",
				Help:      "Total outbound rail calls by rail_id and outcome.",
			}, []string{"rail_id", "outcome"}),

			LedgerInvariantViolations: promauto.NewGaugeVec(prometheus.GaugeOpts{
				Namespace: "payments",
				Name:      "ledger_invariant_violations",
				Help:      "Current count of detected double-entry zero-sum or balance-drift violations (MUST be 0).",
			}, []string{"check"}),
		}
	})
	return defaultMetrics
}
