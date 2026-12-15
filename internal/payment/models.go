package payment

import (
	"math/big"
	"time"

	"github.com/ndhaka007/payments/internal/rail"
)

// Payment is the top-level business payment record (1 Payment -> N Legs -> N Journal Entries).
type Payment struct {
	ID              string           `json:"id"`
	TenantID        string           `json:"tenant_id"`
	IdempotencyKey  string           `json:"idempotency_key"`
	SourceAccountID string           `json:"source_account_id"`
	SourceAsset     string           `json:"source_asset"`
	SourceAmount    *big.Int         `json:"source_amount"`
	DestAsset       string           `json:"dest_asset"`
	DestAmount      *big.Int         `json:"dest_amount"`
	DestRailID      string           `json:"dest_rail_id"`
	DestDetails     rail.Destination `json:"dest_details"`
	QuoteID         *string          `json:"quote_id,omitempty"`
	Status          Status           `json:"status"`
	FailureReason   string           `json:"failure_reason,omitempty"`
	Version         int64            `json:"version"`
	Metadata        map[string]any   `json:"metadata,omitempty"`
	Legs            []Leg            `json:"legs,omitempty"`
	CreatedAt       time.Time        `json:"created_at"`
	UpdatedAt       time.Time        `json:"updated_at"`
}

// Leg tracks an individual execution hop (e.g., Bank Pay-in, USDC Bridge, Destination Payout).
type Leg struct {
	ID          string    `json:"id"`
	PaymentID   string    `json:"payment_id"`
	LegIndex    int       `json:"leg_index"`
	LegType     string    `json:"leg_type"` // PAYIN | FX_BRIDGE | PAYOUT | REVERSAL
	RailID      string    `json:"rail_id"`
	ExternalRef string    `json:"external_ref"`
	RailTxID    string    `json:"rail_tx_id,omitempty"`
	RedirectURL string    `json:"redirect_url,omitempty"`
	AssetCode   string    `json:"asset_code"`
	Amount      *big.Int  `json:"amount"`
	Status      string    `json:"status"` // PENDING | SUBMITTED | SETTLING | SETTLED | FAILED | STATUS_UNKNOWN
	FailureCode string    `json:"failure_code,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// CreatePaymentRequest is the input payload to orchestrate a domestic, stablecoin, or cross-border payment.
type CreatePaymentRequest struct {
	TenantID        string           `json:"tenant_id"`
	IdempotencyKey  string           `json:"idempotency_key"`
	SourceAccountID string           `json:"source_account_id"`
	SourceAsset     string           `json:"source_asset"`
	SourceAmount    *big.Int         `json:"source_amount"`
	DestAsset       string           `json:"dest_asset"`
	DestAmount      *big.Int         `json:"dest_amount"` // Optional for single-currency (defaults to SourceAmount)
	PreferredRailID string           `json:"preferred_rail_id,omitempty"`
	Destination     rail.Destination `json:"destination"`
	QuoteID         *string          `json:"quote_id,omitempty"`
	Metadata        map[string]any   `json:"metadata,omitempty"`
}
