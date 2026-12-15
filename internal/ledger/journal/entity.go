package journal

import (
	"errors"
	"time"

	"github.com/ndhaka007/payments/pkg/types"
)

var ErrNotFound = errors.New("journal: entry not found")

// Entity is the single unified domain & GORM model for `journal_entries`.
type Entity struct {
	ID              string        `json:"id" gorm:"column:id;primaryKey"`
	TenantID        string        `json:"tenant_id" gorm:"column:tenant_id"`
	PaymentID       *string       `json:"payment_id,omitempty" gorm:"column:payment_id"`
	PaymentLegID    *string       `json:"payment_leg_id,omitempty" gorm:"column:payment_leg_id"`
	IdempotencyKey  string        `json:"idempotency_key" gorm:"column:idempotency_key"`
	ReferenceType   string        `json:"reference_type" gorm:"column:reference_type"`
	ReferenceID     string        `json:"reference_id" gorm:"column:reference_id"`
	ReversesEntryID *string       `json:"reverses_entry_id,omitempty" gorm:"column:reverses_entry_id"`
	Description     string        `json:"description" gorm:"column:description"`
	Metadata        types.JSONMap `json:"metadata,omitempty" gorm:"column:metadata;type:jsonb"`
	PostedAt        time.Time     `json:"posted_at" gorm:"column:posted_at"`
}

func (Entity) TableName() string { return "journal_entries" }
