package quote

import (
	"errors"
	"time"

	"github.com/ndhaka007/payments/pkg/types"
)

var (
	ErrNotFound          = errors.New("quote: not found")
	ErrExpired           = errors.New("quote: has expired")
	ErrAlreadyConsumed   = errors.New("quote: already consumed")
	ErrUnsupportedPair   = errors.New("quote: unsupported FX corridor")
)

// Entity is the single unified domain & GORM model for the `quotes` table.
type Entity struct {
	ID           string       `json:"id" gorm:"column:id;primaryKey"`
	TenantID     string       `json:"tenant_id" gorm:"column:tenant_id"`
	SourceAsset  string       `json:"source_asset" gorm:"column:source_asset"`
	DestAsset    string       `json:"dest_asset" gorm:"column:dest_asset"`
	SourceAmount types.BigInt `json:"source_amount" gorm:"column:source_amount;type:numeric(38,0)"`
	DestAmount   types.BigInt `json:"dest_amount" gorm:"column:dest_amount;type:numeric(38,0)"`
	ExchangeRate string       `json:"exchange_rate" gorm:"column:exchange_rate;type:numeric(38,18)"`
	FeeAmount    types.BigInt `json:"fee_amount" gorm:"column:fee_amount;type:numeric(38,0)"`
	FeeAsset     string       `json:"fee_asset" gorm:"column:fee_asset"`
	ExpiresAt    time.Time    `json:"expires_at" gorm:"column:expires_at"`
	Status       string       `json:"status" gorm:"column:status"` // ACTIVE | CONSUMED | EXPIRED
	CreatedAt    time.Time    `json:"created_at" gorm:"column:created_at"`
}

func (Entity) TableName() string { return "quotes" }

type CreateInput struct {
	TenantID     string
	SourceAsset  string
	SourceAmount string
	DestAsset    string
}
