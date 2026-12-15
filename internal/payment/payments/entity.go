package payments

import (
	"errors"
	"time"

	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/pkg/types"
)

var (
	ErrNotFound           = errors.New("payments: not found")
	ErrOptimisticLockFail = errors.New("payments: concurrent modification detected")
)

// Entity is the single unified domain & GORM model for the `payments` table.
type Entity struct {
	ID              string                              `json:"id" gorm:"column:id;primaryKey"`
	TenantID        string                              `json:"tenant_id" gorm:"column:tenant_id"`
	IdempotencyKey  string                              `json:"idempotency_key" gorm:"column:idempotency_key"`
	SourceAccountID string                              `json:"source_account_id" gorm:"column:source_account_id"`
	SourceAsset     string                              `json:"source_asset" gorm:"column:source_asset"`
	SourceAmount    types.BigInt                        `json:"source_amount" gorm:"column:source_amount;type:numeric(38,0)"`
	DestAsset       string                              `json:"dest_asset" gorm:"column:dest_asset"`
	DestAmount      types.BigInt                        `json:"dest_amount" gorm:"column:dest_amount;type:numeric(38,0)"`
	DestRailID      string                                `json:"dest_rail_id" gorm:"column:dest_rail_id"`
	DestDetails     types.EncryptedJSON[rail.Destination] `json:"dest_details" gorm:"column:dest_details;type:jsonb"`
	QuoteID         *string                             `json:"quote_id,omitempty" gorm:"column:quote_id"`
	Status          Status                              `json:"status" gorm:"column:status"`
	FailureReason   string                              `json:"failure_reason,omitempty" gorm:"column:failure_reason"`
	Version         int64                               `json:"version" gorm:"column:version"`
	Metadata        types.JSONMap                       `json:"metadata,omitempty" gorm:"column:metadata;type:jsonb"`
	CreatedAt       time.Time                           `json:"created_at" gorm:"column:created_at"`
	UpdatedAt       time.Time                           `json:"updated_at" gorm:"column:updated_at"`
}

func (Entity) TableName() string { return "payments" }

// CreateInput is the validated input payload for initiating a payment.
type CreateInput struct {
	TenantID        string
	IdempotencyKey  string
	SourceAccountID string
	SourceAsset     string
	SourceAmount    string // Minor units integer string
	DestAsset       string
	DestAmount      string // Optional for single-currency
	PreferredRailID string
	Destination     rail.Destination
	QuoteID         *string
	Metadata        map[string]any
}
