package rail

import (
	"sync"
	"time"
)

type BreakerState string

const (
	BreakerClosed   BreakerState = "CLOSED"
	BreakerOpen     BreakerState = "OPEN"
	BreakerHalfOpen BreakerState = "HALF_OPEN"
)

// CircuitBreaker tracks per-rail health using consecutive failure counts + EWMA success rate.
// It transitions CLOSED -> OPEN -> HALF_OPEN -> CLOSED automatically.
type CircuitBreaker struct {
	mu                  sync.Mutex
	state               BreakerState
	consecutiveFailures int
	failureThreshold    int
	cooldown            time.Duration
	openedAt            time.Time

	// Exponentially Weighted Moving Average (EWMA) of success rate (0.0 to 1.0).
	ewmaSuccessRate float64
	ewmaAlpha       float64
	avgLatencyMs    float64
}

func NewCircuitBreaker(failureThreshold int, cooldown time.Duration) *CircuitBreaker {
	if failureThreshold <= 0 {
		failureThreshold = 3
	}
	if cooldown <= 0 {
		cooldown = 30 * time.Second
	}
	return &CircuitBreaker{
		state:            BreakerClosed,
		failureThreshold: failureThreshold,
		cooldown:         cooldown,
		ewmaSuccessRate:  1.0, // Optimistic start
		ewmaAlpha:        0.2,
		avgLatencyMs:     100.0,
	}
}

// Allow reports whether the rail is currently eligible to receive traffic.
func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case BreakerClosed:
		return true
	case BreakerOpen:
		if time.Since(cb.openedAt) >= cb.cooldown {
			cb.state = BreakerHalfOpen
			return true
		}
		return false
	case BreakerHalfOpen:
		return true
	default:
		return true
	}
}

// RecordSuccess updates EWMA metrics and closes the circuit breaker on recovery.
func (cb *CircuitBreaker) RecordSuccess(latency time.Duration) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.consecutiveFailures = 0
	cb.state = BreakerClosed
	cb.ewmaSuccessRate = cb.ewmaAlpha*1.0 + (1-cb.ewmaAlpha)*cb.ewmaSuccessRate
	cb.avgLatencyMs = cb.ewmaAlpha*float64(latency.Milliseconds()) + (1-cb.ewmaAlpha)*cb.avgLatencyMs
}

// RecordFailure penalizes EWMA metrics and trips the breaker to OPEN when threshold is reached.
func (cb *CircuitBreaker) RecordFailure(latency time.Duration) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.consecutiveFailures++
	cb.ewmaSuccessRate = cb.ewmaAlpha*0.0 + (1-cb.ewmaAlpha)*cb.ewmaSuccessRate
	cb.avgLatencyMs = cb.ewmaAlpha*float64(latency.Milliseconds()) + (1-cb.ewmaAlpha)*cb.avgLatencyMs

	if cb.state == BreakerHalfOpen || cb.consecutiveFailures >= cb.failureThreshold {
		cb.state = BreakerOpen
		cb.openedAt = time.Now()
	}
}

// Snapshot returns current health telemetry for routing score calculations & observability.
func (cb *CircuitBreaker) Snapshot() (state BreakerState, successRate float64, latencyMs float64) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state, cb.ewmaSuccessRate, cb.avgLatencyMs
}
