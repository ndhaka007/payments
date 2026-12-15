package rail

import (
	"context"
	"fmt"
	"math/big"
	"net/http"
	"time"
)

// RailType identifies the category of external payment rail.
type RailType string

const (
	RailTypeBankAPI        RailType = "BANK_API"
	RailTypeBankHostedPage RailType = "BANK_HOSTED_PAGE"
	RailTypeStablecoin     RailType = "STABLECOIN"
)

// FailureClass drives the Safe Failover rules:
//   - FailurePreExec:   Safe to auto-failover to another rail immediately (e.g. 503, 429, rail down).
//   - FailureBusiness:  Do NOT failover; fail payment and release funds (e.g. invalid IBAN, closed acct).
//   - FailureAmbiguous: Do NOT failover blindly (e.g. 504 timeout); poll GetTransferStatus first!
type FailureClass string

const (
	FailurePreExec   FailureClass = "DEFINITIVE_PRE_EXEC"
	FailureBusiness  FailureClass = "BUSINESS_REJECTED"
	FailureAmbiguous FailureClass = "AMBIGUOUS_TIMEOUT"
)

// RailError is a typed error returned by RailAdapters so the orchestrator and router
// can make deterministic failover and circuit-breaker decisions.
type RailError struct {
	RailID string
	Class  FailureClass
	Code   string
	Err    error
}

func (e *RailError) Error() string {
	return fmt.Sprintf("rail[%s] (%s:%s): %v", e.RailID, e.Class, e.Code, e.Err)
}

func (e *RailError) Unwrap() error { return e.Err }

// Capabilities declares what a concrete rail supports (used by the Smart Router).
type Capabilities struct {
	RailID                     string   `json:"rail_id"`
	RailType                   RailType `json:"rail_type"`
	SupportedAssets            []string `json:"supported_assets"`
	SupportsPayin              bool     `json:"supports_payin"`
	SupportsPayout             bool     `json:"supports_payout"`
	SupportsHostedRedirect     bool     `json:"supports_hosted_redirect"`
	SupportsReversal           bool     `json:"supports_reversal"`
	SettlementModel            string   `json:"settlement_model"` // INSTANT | BATCH | ONCHAIN_FINALITY
	EstimatedSettlementSeconds int      `json:"estimated_settlement_seconds"`
	BaseFeeMinorUnits          int64    `json:"base_fee_minor_units"`
	Priority                   int      `json:"priority"` // Higher = preferred tie-breaker
}

// SupportsAsset checks if the rail handles a given asset code.
func (c Capabilities) SupportsAsset(asset string) bool {
	for _, a := range c.SupportedAssets {
		if a == asset {
			return true
		}
	}
	return false
}

// Destination describes where funds are being sent (bank account or blockchain wallet).
type Destination struct {
	Type            string            `json:"type"` // IBAN | ACH | UPI | WALLET_EVM | WALLET_SOL
	AccountNumber   string            `json:"account_number,omitempty"`
	RoutingNumber   string            `json:"routing_number,omitempty"`
	IBAN            string            `json:"iban,omitempty"`
	WalletAddress   string            `json:"wallet_address,omitempty"`
	BeneficiaryName string            `json:"beneficiary_name,omitempty"`
	Extra           map[string]string `json:"extra,omitempty"`
}

// PayoutRequest is the canonical outbound transfer request sent to any rail.
type PayoutRequest struct {
	PaymentID   string
	LegID       string
	ExternalRef string // Deterministic idempotency reference sent to the external bank/chain
	Asset       string
	Amount      *big.Int
	Destination Destination
}

// PayinRequest initiates an inbound funding flow (e.g. hosted bank page or deposit address).
type PayinRequest struct {
	PaymentID   string
	LegID       string
	ExternalRef string
	Asset       string
	Amount      *big.Int
	ReturnURL   string
}

// SubmissionResult is returned synchronously when a rail accepts a payout.
type SubmissionResult struct {
	RailTxID string
	Status   string // SUBMITTED | SETTLING | SETTLED
}

// PayinInstructions tells the client how to complete an inbound payment.
type PayinInstructions struct {
	Type           string    `json:"type"` // HOSTED_REDIRECT | BANK_TRANSFER | ONCHAIN_DEPOSIT
	RedirectURL    string    `json:"redirect_url,omitempty"`
	DepositAddress string    `json:"deposit_address,omitempty"`
	ReferenceCode  string    `json:"reference_code,omitempty"`
	ExpiresAt      time.Time `json:"expires_at"`
}

// TransferStatus represents the polled state of an external rail transaction.
type TransferStatus struct {
	RailTxID string
	Status   string // PENDING | SETTLING | SETTLED | FAILED | NOT_FOUND
	Reason   string
}

// Event is a normalized webhook or chain-indexer event from any rail.
type Event struct {
	ProviderEventID string `json:"provider_event_id"`
	RailID          string `json:"rail_id"`
	ExternalRef     string `json:"external_ref"`
	RailTxID        string `json:"rail_tx_id"`
	Type            string `json:"type"` // SETTLED | FAILED | REVERSED | PAYIN_CONFIRMED
	Reason          string `json:"reason,omitempty"`
}

//go:generate mockgen -source=adapter.go -destination=mocks/mock_adapter.go -package=mocks

// RailAdapter is the core STRATEGY PATTERN interface.
// Every banking API, hosted bank page, or stablecoin chain implements this single contract.
type RailAdapter interface {
	Capabilities() Capabilities
	ValidateDestination(ctx context.Context, dest Destination) error
	InitiatePayout(ctx context.Context, req PayoutRequest) (SubmissionResult, error)
	InitiatePayin(ctx context.Context, req PayinRequest) (PayinInstructions, error)
	GetTransferStatus(ctx context.Context, externalRef string) (TransferStatus, error)
	ParseWebhook(ctx context.Context, headers http.Header, rawBody []byte) ([]Event, error)
}
