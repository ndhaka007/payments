package posting

import (
	"errors"
	"math/big"
	"time"

	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/pkg/types"
)

var (
	ErrEmptyPostings   = errors.New("posting: journal entry requires at least 2 postings")
	ErrInvalidAmount   = errors.New("posting: amount must be strictly positive")
	ErrUnbalancedEntry = errors.New("posting: debits do not equal credits per asset")
)

// Request is one debit or credit line submitted to be posted.
type Request struct {
	AccountID string            `json:"account_id"`
	AssetCode string            `json:"asset_code"`
	Direction account.Direction `json:"direction"`
	Amount    *big.Int          `json:"amount"`
}

// Entity is the single unified domain & GORM model for `postings`.
type Entity struct {
	ID             string            `json:"id" gorm:"column:id;primaryKey"`
	JournalEntryID string            `json:"journal_entry_id" gorm:"column:journal_entry_id"`
	AccountID      string            `json:"account_id" gorm:"column:account_id"`
	AssetCode      string            `json:"asset_code" gorm:"column:asset_code"`
	Direction      account.Direction `json:"direction" gorm:"column:direction"`
	Amount         types.BigInt      `json:"amount" gorm:"column:amount;type:numeric(38,0)"`
	CreatedAt      time.Time         `json:"created_at" gorm:"column:created_at"`
}

func (Entity) TableName() string { return "postings" }
