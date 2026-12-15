package api

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/idempotency"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

type responseRecorder struct {
	http.ResponseWriter
	statusCode int
	body       bytes.Buffer
}

func (r *responseRecorder) WriteHeader(code int) {
	r.statusCode = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	r.body.Write(b)
	return r.ResponseWriter.Write(b)
}

// LoggingMiddleware logs every HTTP request with request_id, latency, and status using Zap.
func LoggingMiddleware(next http.Handler) http.Handler {
	log := logger.Default().With(zap.String("component", "http"))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := r.Header.Get("X-Request-ID")
		if reqID == "" {
			reqID = id.New("rq_")
		}
		w.Header().Set("X-Request-ID", reqID)

		rec := &responseRecorder{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(rec, r)

		log.Info("http request",
			zap.String("request_id", reqID),
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.Int("status", rec.statusCode),
			zap.Int64("latency_ms", time.Since(start).Milliseconds()),
		)
	})
}

// JWTMiddleware validates `Authorization: Bearer <jwt>` and injects verified Claims into context.
func JWTMiddleware(jwtMgr *auth.JWTManager, requireAuth bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Public health & webhook endpoints bypass user JWT (webhooks use provider signatures).
			if r.URL.Path == "/healthz" || strings.HasPrefix(r.URL.Path, "/v1/webhooks/") {
				next.ServeHTTP(w, r)
				return
			}

			header := r.Header.Get("Authorization")
			if header == "" {
				if !requireAuth {
					next.ServeHTTP(w, r)
					return
				}
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing Authorization Bearer token"})
				return
			}

			tokenStr := strings.TrimSpace(strings.TrimPrefix(header, "Bearer "))
			claims, err := jwtMgr.Verify(tokenStr)
			if err != nil {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
				return
			}
			next.ServeHTTP(w, r.WithContext(auth.WithClaims(r.Context(), claims)))
		})
	}
}

// IdempotencyMiddleware enforces Idempotency-Key on mutating endpoints using Redis + PostgreSQL.
func IdempotencyMiddleware(store idempotency.Store, ttl time.Duration) func(http.Handler) http.Handler {
	log := logger.Default().With(zap.String("component", "http_idempotency"))
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if store == nil || (r.Method != http.MethodPost && r.Method != http.MethodPut) {
				next.ServeHTTP(w, r)
				return
			}

			key := r.Header.Get("Idempotency-Key")
			if key == "" {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": "Idempotency-Key header is required for mutating requests",
				})
				return
			}

			tenantID := auth.TenantIDFromContext(r.Context())
			rawBody, err := io.ReadAll(r.Body)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(rawBody))
			reqHash := idempotency.HashPayload(rawBody)

			cached, err := store.Acquire(r.Context(), tenantID, r.URL.Path, key, reqHash, ttl)
			if err != nil {
				switch {
				case errors.Is(err, idempotency.ErrInProgress):
					w.Header().Set("Retry-After", "2")
					writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
				case errors.Is(err, idempotency.ErrPayloadMismatch):
					writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
				default:
					log.Error("idempotency acquire failed", zap.Error(err))
					writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal idempotency error"})
				}
				return
			}

			if cached != nil {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Idempotency-Replayed", "true")
				w.WriteHeader(cached.StatusCode)
				_, _ = w.Write(cached.Body)
				return
			}

			rec := &responseRecorder{ResponseWriter: w, statusCode: http.StatusOK}
			next.ServeHTTP(rec, r)

			if rec.statusCode >= 500 {
				_ = store.Release(r.Context(), tenantID, r.URL.Path, key)
			} else {
				_ = store.Complete(r.Context(), tenantID, r.URL.Path, key, rec.statusCode, rec.body.Bytes())
			}
		})
	}
}
