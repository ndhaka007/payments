package api

import (
	"net/http"
	"time"

	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/idempotency"
)

// NewRouter builds the HTTP/JSON gateway router with Logging -> JWT -> Idempotency middleware.
func NewRouter(
	h *Handlers,
	jwtMgr *auth.JWTManager,
	requireAuth bool,
	idemStore idempotency.Store,
	idemTTL time.Duration,
) http.Handler {
	mux := http.NewServeMux()
	idem := IdempotencyMiddleware(idemStore, idemTTL)

	mux.HandleFunc("GET /healthz", h.Healthz)
	mux.HandleFunc("GET /v1/rails", h.ListRails)

	mux.Handle("POST /v1/accounts", idem(http.HandlerFunc(h.CreateAccount)))
	mux.Handle("POST /v1/accounts/{id}/deposit", idem(http.HandlerFunc(h.Deposit)))
	mux.HandleFunc("GET /v1/accounts/{id}/balances", h.GetBalance)

	mux.Handle("POST /v1/payments", idem(http.HandlerFunc(h.CreatePayment)))
	mux.HandleFunc("GET /v1/payments/{id}", h.GetPayment)

	mux.HandleFunc("POST /v1/webhooks/rails/{rail_id}", h.RailWebhook)

	return LoggingMiddleware(JWTMiddleware(jwtMgr, requireAuth)(mux))
}
