package webhook

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

// EventDispatcher processes normalized, inbox-deduplicated rail events (implemented by payment.Core).
type EventDispatcher interface {
	HandleRailEvent(ctx context.Context, ev rail.Event) error
}

// Handler exposes external bank/chain HTTP webhook ingress with HMAC verification + inbox deduplication.
type Handler struct {
	repo       Repository
	registry   *rail.Registry
	dispatcher EventDispatcher
	secret     string
	log        *zap.Logger
}

func NewHandler(repo Repository, registry *rail.Registry, dispatcher EventDispatcher, hmacSecret string) *Handler {
	return &Handler{
		repo:       repo,
		registry:   registry,
		dispatcher: dispatcher,
		secret:     hmacSecret,
		log:        logger.Default().With(zap.String("component", "webhook")),
	}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/webhooks/rails/{rail_id}", h.HandleRailWebhook)
}

func (h *Handler) HandleRailWebhook(w http.ResponseWriter, r *http.Request) {
	railID := r.PathValue("rail_id")
	adapter, ok := h.registry.Get(railID)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown rail_id"})
		return
	}

	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
		return
	}

	// Verify HMAC-SHA256 signature + 5-minute replay window before parsing payload.
	if err := VerifySignature(h.secret, r.Header.Get("X-Signature"), raw, time.Now().UTC(), DefaultReplayWindow); err != nil {
		h.log.Warn("webhook signature verification failed", zap.String("rail_id", railID), zap.Error(err))
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}

	events, err := adapter.ParseWebhook(r.Context(), r.Header, raw)
	if err != nil {
		h.log.Warn("invalid rail webhook", zap.String("rail_id", railID), zap.Error(err))
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	processed := 0
	for _, ev := range events {
		inserted, err := h.repo.RecordOnce(r.Context(), railID, ev.ProviderEventID)
		if err != nil {
			h.log.Error("inbox dedup error", zap.String("rail_id", railID), zap.Error(err))
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
			return
		}
		if !inserted {
			continue
		}
		if h.dispatcher != nil {
			if err := h.dispatcher.HandleRailEvent(r.Context(), ev); err != nil {
				h.log.Error("failed to dispatch rail webhook event",
					zap.String("rail_id", railID), zap.String("external_ref", ev.ExternalRef), zap.Error(err))
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "event processing failed"})
				return
			}
		}
		processed++
	}
	writeJSON(w, http.StatusOK, map[string]any{"received": len(events), "processed": processed})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
