package rail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ndhaka007/payments/pkg/id"
)

// MockStablecoinAdapter is a concrete RailAdapter Strategy simulating an on-chain stablecoin rail
// (e.g. USDC on Base or Solana) with address validation, deterministic ExternalRef, and finality.
type MockStablecoinAdapter struct {
	caps         Capabilities
	mu           sync.RWMutex
	simulateDown bool
	txStatuses   map[string]TransferStatus
}

func NewMockStablecoinAdapter(cfg AdapterConfig) (RailAdapter, error) {
	assets := cfg.Assets
	if len(assets) == 0 {
		assets = []string{"USDC_BASE", "USDC_SOL"}
	}
	return &MockStablecoinAdapter{
		caps: Capabilities{
			RailID:                     cfg.RailID,
			RailType:                   RailTypeStablecoin,
			SupportedAssets:            assets,
			SupportsPayin:              true,
			SupportsPayout:             true,
			SupportsHostedRedirect:     false,
			SupportsReversal:           false, // On-chain transfers are irreversible
			SettlementModel:            "ONCHAIN_FINALITY",
			EstimatedSettlementSeconds: 2,
			BaseFeeMinorUnits:          10, // Low L2 gas fee
			Priority:                   cfg.Priority,
		},
		txStatuses: make(map[string]TransferStatus),
	}, nil
}

func (s *MockStablecoinAdapter) SetDown(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.simulateDown = down
}

func (s *MockStablecoinAdapter) Capabilities() Capabilities { return s.caps }

func (s *MockStablecoinAdapter) ValidateDestination(_ context.Context, dest Destination) error {
	addr := strings.TrimSpace(dest.WalletAddress)
	if len(addr) < 20 {
		return &RailError{
			RailID: s.caps.RailID,
			Class:  FailureBusiness,
			Code:   "INVALID_WALLET_ADDRESS",
			Err:    errors.New("wallet_address is missing or too short"),
		}
	}
	return nil
}

func (s *MockStablecoinAdapter) InitiatePayout(_ context.Context, req PayoutRequest) (SubmissionResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.simulateDown {
		return SubmissionResult{}, &RailError{
			RailID: s.caps.RailID,
			Class:  FailurePreExec,
			Code:   "RPC_NODE_UNAVAILABLE",
			Err:    errors.New("simulated blockchain RPC outage"),
		}
	}

	if existing, ok := s.txStatuses[req.ExternalRef]; ok {
		return SubmissionResult{RailTxID: existing.RailTxID, Status: existing.Status}, nil
	}

	txHash := "0x" + id.New("") + id.New("")
	s.txStatuses[req.ExternalRef] = TransferStatus{
		RailTxID: txHash,
		Status:   "SETTLED",
	}
	return SubmissionResult{RailTxID: txHash, Status: "SETTLED"}, nil
}

func (s *MockStablecoinAdapter) InitiatePayin(_ context.Context, req PayinRequest) (PayinInstructions, error) {
	return PayinInstructions{
		Type:           "ONCHAIN_DEPOSIT",
		DepositAddress: "0x71C7656EC7ab88b098defB751B7401B5f6d8976F",
		ReferenceCode:  req.ExternalRef,
		ExpiresAt:      time.Now().Add(30 * time.Minute),
	}, nil
}

func (s *MockStablecoinAdapter) GetTransferStatus(_ context.Context, externalRef string) (TransferStatus, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if st, ok := s.txStatuses[externalRef]; ok {
		return st, nil
	}
	return TransferStatus{Status: "NOT_FOUND"}, nil
}

func (s *MockStablecoinAdapter) ParseWebhook(_ context.Context, _ http.Header, rawBody []byte) ([]Event, error) {
	var ev Event
	if err := json.Unmarshal(rawBody, &ev); err != nil {
		return nil, fmt.Errorf("stablecoin_mock.ParseWebhook: %w", err)
	}
	ev.RailID = s.caps.RailID
	return []Event{ev}, nil
}
