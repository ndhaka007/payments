package webhook

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

// Handler exposes ONLY the raw HTTP endpoints that cannot be gRPC:
//   - GET  /healthz                       (Kubernetes HTTP liveness probe)
//   - POST /v1/webhooks/rails/{rail_id}   (External bank/chain HTTP webhook ingress)
type Handler struct {
	repo     Repository
	registry *rail.Registry
	log      *zap.Logger
}

func NewHandler(repo Repository, registry *rail.Registry) *Handler {
	return &Handler{
		repo:     repo,
		registry: registry,
		log:      logger.Default().With(zap.String("component", "webhook")),
	}
}

// RegisterRoutes mounts strictly the external bank/chain webhook ingress route.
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
			continue // Duplicate provider webhook ignored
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
