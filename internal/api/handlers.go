package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/payment"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/internal/validation"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/money"
)

type Handlers struct {
	ledger   *ledger.Service
	payments *payment.Orchestrator
	payRepo  payment.Repository
	registry *rail.Registry
}

func NewHandlers(
	ledgerSvc *ledger.Service,
	payments *payment.Orchestrator,
	payRepo payment.Repository,
	registry *rail.Registry,
) *Handlers {
	return &Handlers{
		ledger:   ledgerSvc,
		payments: payments,
		payRepo:  payRepo,
		registry: registry,
	}
}

func (h *Handlers) Healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handlers) CreateAccount(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Code           string             `json:"code"`
		AssetCode      string             `json:"asset_code"`
		AccountType    ledger.AccountType `json:"account_type"`
		AllowOverdraft bool               `json:"allow_overdraft"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json body"})
		return
	}

	if err := (validation.CreateAccountInput{
		Code:        body.Code,
		AssetCode:   body.AssetCode,
		AccountType: string(body.AccountType),
	}).Validate(); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		return
	}

	if body.AccountType == "" {
		body.AccountType = ledger.AccountTypeLiability
	}

	acc, err := h.ledger.CreateAccount(r.Context(), auth.TenantIDFromContext(r.Context()), body.Code, body.AssetCode, body.AccountType, body.AllowOverdraft)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, acc)
}

func (h *Handlers) Deposit(w http.ResponseWriter, r *http.Request) {
	accountID := r.PathValue("id")
	var body struct {
		Amount string `json:"amount"`
		Asset  string `json:"asset"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json body"})
		return
	}

	if err := (validation.DepositInput{
		AccountID: accountID,
		Amount:    body.Amount,
		Asset:     body.Asset,
	}).Validate(); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		return
	}

	amt, _ := money.Parse(body.Amount, body.Asset)
	tenantID := auth.TenantIDFromContext(r.Context())
	fundingAcc, err := h.ledger.GetOrCreateSystemAccount(
		r.Context(), tenantID,
		fmt.Sprintf("rail:funding:clearing:%s", body.Asset),
		body.Asset, ledger.AccountTypeAsset, true,
	)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" {
		idemKey = id.New("dp_")
	}

	entry, err := h.ledger.PostJournalEntry(r.Context(), ledger.PostJournalRequest{
		TenantID:       tenantID,
		IdempotencyKey: "deposit:" + idemKey,
		ReferenceType:  "DEPOSIT",
		ReferenceID:    accountID,
		Description:    fmt.Sprintf("Deposit %s %s to account %s", amt.String(), amt.Asset, accountID),
		Postings: []ledger.PostingRequest{
			{AccountID: fundingAcc.ID, AssetCode: body.Asset, Direction: ledger.DirectionDebit, Amount: amt.Value},
			{AccountID: accountID, AssetCode: body.Asset, Direction: ledger.DirectionCredit, Amount: amt.Value},
		},
	})
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, entry)
}

func (h *Handlers) GetBalance(w http.ResponseWriter, r *http.Request) {
	bal, err := h.ledger.GetBalance(r.Context(), r.PathValue("id"))
	if err != nil {
		if errors.Is(err, ledger.ErrAccountNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"account_id":     bal.AccountID,
		"asset_code":     bal.AssetCode,
		"posted_balance": bal.PostedBalance.String(),
		"version":        bal.Version,
		"updated_at":     bal.UpdatedAt,
	})
}

func (h *Handlers) CreatePayment(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceAccountID string           `json:"source_account_id"`
		SourceAsset     string           `json:"source_asset"`
		SourceAmount    string           `json:"source_amount"`
		DestAsset       string           `json:"dest_asset"`
		DestAmount      string           `json:"dest_amount"`
		PreferredRailID string           `json:"preferred_rail_id"`
		Destination     rail.Destination `json:"destination"`
		QuoteID         *string          `json:"quote_id"`
		Metadata        map[string]any   `json:"metadata"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json body"})
		return
	}

	if err := (validation.CreatePaymentInput{
		SourceAccountID: body.SourceAccountID,
		SourceAsset:     body.SourceAsset,
		SourceAmount:    body.SourceAmount,
		DestAsset:       body.DestAsset,
		DestAmount:      body.DestAmount,
		DestType:        body.Destination.Type,
		IBAN:            body.Destination.IBAN,
		AccountNumber:   body.Destination.AccountNumber,
		WalletAddress:   body.Destination.WalletAddress,
	}).Validate(); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		return
	}

	srcAmt, _ := money.Parse(body.SourceAmount, body.SourceAsset)
	destAsset := body.DestAsset
	if destAsset == "" {
		destAsset = body.SourceAsset
	}
	destAmt := srcAmt
	if body.DestAmount != "" {
		destAmt, _ = money.Parse(body.DestAmount, destAsset)
	}

	p, err := h.payments.ExecutePayment(r.Context(), payment.CreatePaymentRequest{
		TenantID:        auth.TenantIDFromContext(r.Context()),
		IdempotencyKey:  r.Header.Get("Idempotency-Key"),
		SourceAccountID: body.SourceAccountID,
		SourceAsset:     body.SourceAsset,
		SourceAmount:    srcAmt.Value,
		DestAsset:       destAsset,
		DestAmount:      destAmt.Value,
		PreferredRailID: body.PreferredRailID,
		Destination:     body.Destination,
		QuoteID:         body.QuoteID,
		Metadata:        body.Metadata,
	})
	if err != nil {
		if errors.Is(err, ledger.ErrInsufficientFunds) {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, p)
}

func (h *Handlers) GetPayment(w http.ResponseWriter, r *http.Request) {
	p, err := h.payments.GetPayment(r.Context(), r.PathValue("id"))
	if err != nil {
		if errors.Is(err, payment.ErrPaymentNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (h *Handlers) ListRails(w http.ResponseWriter, _ *http.Request) {
	adapters := h.registry.List()
	caps := make([]rail.Capabilities, 0, len(adapters))
	for _, a := range adapters {
		caps = append(caps, a.Capabilities())
	}
	writeJSON(w, http.StatusOK, map[string]any{"rails": caps})
}

func (h *Handlers) RailWebhook(w http.ResponseWriter, r *http.Request) {
	railID := r.PathValue("rail_id")
	adapter, ok := h.registry.Get(railID)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown rail_id"})
		return
	}

	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read webhook payload"})
		return
	}

	events, err := adapter.ParseWebhook(r.Context(), r.Header, raw)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	processed := 0
	for _, ev := range events {
		inserted, err := h.payRepo.RecordInboxEvent(r.Context(), railID, ev.ProviderEventID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if !inserted {
			continue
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
