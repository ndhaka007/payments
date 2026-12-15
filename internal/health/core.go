package health

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	grpchealth "google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"gorm.io/gorm"
)

// StatusReport is the structured readiness payload returned by /readyz.
type StatusReport struct {
	Status   string            `json:"status"`
	Services map[string]string `json:"services"`
}

// Core owns liveness, dependency readiness (PostgreSQL + Redis), and gRPC health probes.
type Core struct {
	db      *gorm.DB
	redis   *redis.Client
	Metrics *Metrics
}

func NewCore(db *gorm.DB, rdb *redis.Client) *Core {
	return &Core{
		db:      db,
		redis:   rdb,
		Metrics: DefaultMetrics(),
	}
}

// CheckReadiness verifies PostgreSQL and Redis connectivity with a tight timeout.
func (c *Core) CheckReadiness(ctx context.Context) (StatusReport, bool) {
	checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	report := StatusReport{
		Status:   "ok",
		Services: make(map[string]string),
	}
	healthy := true

	if c.db != nil {
		if sqlDB, err := c.db.DB(); err != nil || sqlDB.PingContext(checkCtx) != nil {
			report.Services["postgres"] = "down"
			healthy = false
		} else {
			report.Services["postgres"] = "up"
		}
	}

	if c.redis != nil {
		if err := c.redis.Ping(checkCtx).Err(); err != nil {
			report.Services["redis"] = "degraded"
		} else {
			report.Services["redis"] = "up"
		}
	}

	if !healthy {
		report.Status = "unhealthy"
	}
	return report, healthy
}

// RegisterGRPC registers the standard Kubernetes grpc.health.v1.Health service.
func (c *Core) RegisterGRPC(srv *grpc.Server) {
	h := grpchealth.NewServer()
	h.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	h.SetServingStatus("ledger.v1.LedgerService", healthpb.HealthCheckResponse_SERVING)
	h.SetServingStatus("payment.v1.PaymentService", healthpb.HealthCheckResponse_SERVING)
	h.SetServingStatus("quote.v1.QuoteService", healthpb.HealthCheckResponse_SERVING)
	h.SetServingStatus("rail.v1.RailService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, h)
}
