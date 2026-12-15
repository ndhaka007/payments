package rail

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/ndhaka007/payments/internal/health"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

var ErrNoEligibleRail = errors.New("router: no healthy eligible rail found for corridor")

// RouteRequest describes what the Smart Router needs to route.
type RouteRequest struct {
	Asset           string
	PreferredRailID string // Optional hint; still filtered by health unless it's the only option
	RequirePayin    bool
	RequirePayout   bool
	RequireHosted   bool
}

// RouteCandidate is a scored, eligible rail returned in descending score order.
type RouteCandidate struct {
	Adapter     RailAdapter
	Score       float64
	SuccessRate float64
	State       BreakerState
}

// SmartRouter implements Filter -> Score -> Select with per-rail Circuit Breakers.
type SmartRouter struct {
	registry *Registry
	mu       sync.RWMutex
	breakers map[string]*CircuitBreaker
	log      *zap.Logger
}

func NewSmartRouter(registry *Registry) *SmartRouter {
	return &SmartRouter{
		registry: registry,
		breakers: make(map[string]*CircuitBreaker),
		log:      logger.Default().With(zap.String("component", "rail_router")),
	}
}

func (r *SmartRouter) breakerFor(railID string) *CircuitBreaker {
	r.mu.RLock()
	cb, ok := r.breakers[railID]
	r.mu.RUnlock()
	if ok {
		return cb
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if cb, ok = r.breakers[railID]; !ok {
		cb = NewCircuitBreaker(3, 30*time.Second)
		r.breakers[railID] = cb
	}
	return cb
}

// Route returns an ordered slice of healthy candidate rails (primary first, then fallbacks).
func (r *SmartRouter) Route(ctx context.Context, req RouteRequest) ([]RouteCandidate, error) {
	all := r.registry.List()
	candidates := make([]RouteCandidate, 0, len(all))

	for _, adapter := range all {
		caps := adapter.Capabilities()
		// 1. Hard Filters
		if !caps.SupportsAsset(req.Asset) {
			continue
		}
		if req.RequirePayin && !caps.SupportsPayin {
			continue
		}
		if req.RequirePayout && !caps.SupportsPayout {
			continue
		}
		if req.RequireHosted && !caps.SupportsHostedRedirect {
			continue
		}

		cb := r.breakerFor(caps.RailID)
		if !cb.Allow() {
			r.log.Warn("skipping rail with OPEN circuit breaker",
				zap.String("rail_id", caps.RailID), zap.String("asset", req.Asset))
			continue
		}

		// 2. Dynamic Weighted Score:
		//    Higher success rate (0..100), lower fee, lower latency, higher priority.
		state, sr, latencyMs := cb.Snapshot()
		score := (sr * 100.0) - (float64(caps.BaseFeeMinorUnits) * 0.05) - (latencyMs * 0.01) + float64(caps.Priority)*2.0
		if req.PreferredRailID != "" && caps.RailID == req.PreferredRailID {
			score += 15.0 // Prefer requested rail when healthy, but still allow failover if degraded
		}

		candidates = append(candidates, RouteCandidate{
			Adapter:     adapter,
			Score:       score,
			SuccessRate: sr,
			State:       state,
		})
	}

	if len(candidates) == 0 {
		return nil, ErrNoEligibleRail
	}

	// 3. Sort descending by composite score (highest success rate / best rail first).
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Score > candidates[j].Score
	})

	r.log.Info("routed payment candidates",
		zap.String("asset", req.Asset),
		zap.String("primary_rail", candidates[0].Adapter.Capabilities().RailID),
		zap.Float64("primary_score", candidates[0].Score),
		zap.Int("candidates_count", len(candidates)),
	)
	return candidates, nil
}

// RecordOutcome feeds execution results back into the rail's circuit breaker, EWMA metrics, and Prometheus.
func (r *SmartRouter) RecordOutcome(_ context.Context, railID string, success bool, latency time.Duration) {
	cb := r.breakerFor(railID)
	outcome := "success"
	if success {
		cb.RecordSuccess(latency)
	} else {
		outcome = "failure"
		cb.RecordFailure(latency)
	}
	health.DefaultMetrics().RailRequestsTotal.WithLabelValues(railID, outcome).Inc()
	state, sr, _ := cb.Snapshot()
	r.log.Debug("recorded rail outcome",
		zap.String("rail_id", railID),
		zap.Bool("success", success),
		zap.String("breaker_state", string(state)),
		zap.Float64("ewma_success_rate", sr),
	)
}
