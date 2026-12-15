package legs

import (
	"time"

	"github.com/ndhaka007/payments/pkg/types"
)

// Entity is the single unified domain & GORM model for the `payment_legs` table.
type Entity struct {
	ID          string       `json:"id" gorm:"column:id;primaryKey"`
	PaymentID   string       `json:"payment_id" gorm:"column:payment_id"`
	LegIndex    int          `json:"leg_index" gorm:"column:leg_index"`
	LegType     string       `json:"leg_type" gorm:"column:leg_type"` // PAYIN | FX_BRIDGE | PAYOUT | REVERSAL
	RailID      string       `json:"rail_id" gorm:"column:rail_id"`
	ExternalRef string       `json:"external_ref" gorm:"column:external_ref"`
	RailTxID    string       `json:"rail_tx_id,omitempty" gorm:"column:rail_tx_id"`
	RedirectURL string       `json:"redirect_url,omitempty" gorm:"column:redirect_url"`
	AssetCode   string       `json:"asset_code" gorm:"column:asset_code"`
	Amount      types.BigInt `json:"amount" gorm:"column:amount;type:numeric(38,0)"`
	Status      string       `json:"status" gorm:"column:status"`
	FailureCode string       `json:"failure_code,omitempty" gorm:"column:failure_code"`
	CreatedAt   time.Time    `json:"created_at" gorm:"column:created_at"`
	UpdatedAt   time.Time    `json:"updated_at" gorm:"column:updated_at"`
}

func (Entity) TableName() string { return "payment_legs" }
