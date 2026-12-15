package rail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/ndhaka007/payments/pkg/id"
)

// MockBankAdapter is a concrete RailAdapter Strategy simulating a Banking API / Hosted Bank Page.
// It supports fault injection (SimulateDown) so you can test Smart Router failover & circuit breakers.
type MockBankAdapter struct {
	caps         Capabilities
	mu           sync.RWMutex
	simulateDown bool
	txStatuses   map[string]TransferStatus
}

func NewMockBankAdapter(cfg AdapterConfig) (RailAdapter, error) {
	assets := cfg.Assets
	if len(assets) == 0 {
		assets = []string{"USD", "EUR", "INR"}
	}
	return &MockBankAdapter{
		caps: Capabilities{
			RailID:                     cfg.RailID,
			RailType:                   cfg.RailType,
			SupportedAssets:            assets,
			SupportsPayin:              true,
			SupportsPayout:             true,
			SupportsHostedRedirect:     cfg.RailType == RailTypeBankHostedPage,
			SupportsReversal:           true,
			SettlementModel:            "INSTANT",
			EstimatedSettlementSeconds: 5,
			BaseFeeMinorUnits:          50,
			Priority:                   cfg.Priority,
		},
		txStatuses: make(map[string]TransferStatus),
	}, nil
}

// SetDown toggles simulated bank outage (returns FailurePreExec so Router fails over cleanly).
func (b *MockBankAdapter) SetDown(down bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.simulateDown = down
}

func (b *MockBankAdapter) Capabilities() Capabilities { return b.caps }

func (b *MockBankAdapter) ValidateDestination(_ context.Context, dest Destination) error {
	if dest.IBAN == "" && dest.AccountNumber == "" {
		return &RailError{
			RailID: b.caps.RailID,
			Class:  FailureBusiness,
			Code:   "INVALID_BANK_DESTINATION",
			Err:    errors.New("either iban or account_number is required for bank rails"),
		}
	}
	return nil
}

func (b *MockBankAdapter) InitiatePayout(_ context.Context, req PayoutRequest) (SubmissionResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.simulateDown {
		return SubmissionResult{}, &RailError{
			RailID: b.caps.RailID,
			Class:  FailurePreExec,
			Code:   "BANK_503_UNAVAILABLE",
			Err:    errors.New("simulated bank gateway outage"),
		}
	}

	// Idempotent check on ExternalRef: if already submitted, return existing tx ID.
	if existing, ok := b.txStatuses[req.ExternalRef]; ok {
		return SubmissionResult{RailTxID: existing.RailTxID, Status: existing.Status}, nil
	}

	railTxID := "bnk_" + id.New("")[:10]
	b.txStatuses[req.ExternalRef] = TransferStatus{
		RailTxID: railTxID,
		Status:   "SETTLED",
	}
	return SubmissionResult{RailTxID: railTxID, Status: "SETTLED"}, nil
}

func (b *MockBankAdapter) InitiatePayin(_ context.Context, req PayinRequest) (PayinInstructions, error) {
	b.mu.RLock()
	down := b.simulateDown
	b.mu.RUnlock()
	if down {
		return PayinInstructions{}, &RailError{
			RailID: b.caps.RailID,
			Class:  FailurePreExec,
			Code:   "BANK_503_UNAVAILABLE",
			Err:    errors.New("simulated bank page outage"),
		}
	}

	return PayinInstructions{
		Type:          "HOSTED_REDIRECT",
		RedirectURL:   fmt.Sprintf("https://sandbox-bank.example.com/pay/%s?ref=%s", b.caps.RailID, req.ExternalRef),
		ReferenceCode: req.ExternalRef,
		ExpiresAt:     time.Now().Add(15 * time.Minute),
	}, nil
}

func (b *MockBankAdapter) GetTransferStatus(_ context.Context, externalRef string) (TransferStatus, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if st, ok := b.txStatuses[externalRef]; ok {
		return st, nil
	}
	return TransferStatus{Status: "NOT_FOUND"}, nil
}

func (b *MockBankAdapter) ParseWebhook(_ context.Context, _ http.Header, rawBody []byte) ([]Event, error) {
	var ev Event
	if err := json.Unmarshal(rawBody, &ev); err != nil {
		return nil, fmt.Errorf("bank_mock.ParseWebhook: %w", err)
	}
	ev.RailID = b.caps.RailID
	return []Event{ev}, nil
}
