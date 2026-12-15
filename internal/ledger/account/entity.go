package account

import (
	"errors"
	"time"

	"github.com/ndhaka007/payments/pkg/types"
)

type Type string

const (
	TypeAsset     Type = "ASSET"
	TypeLiability Type = "LIABILITY"
	TypeEquity    Type = "EQUITY"
	TypeRevenue   Type = "REVENUE"
	TypeExpense   Type = "EXPENSE"
)

type Direction string

const (
	DirectionDebit  Direction = "DEBIT"
	DirectionCredit Direction = "CREDIT"
)

func NormalBalanceFor(t Type) Direction {
	switch t {
	case TypeAsset, TypeExpense:
		return DirectionDebit
	default:
		return DirectionCredit
	}
}

var (
	ErrNotFound          = errors.New("account: not found")
	ErrInactive          = errors.New("account: is not active")
	ErrAssetMismatch     = errors.New("account: posting asset does not match account asset")
	ErrInsufficientFunds = errors.New("account: insufficient funds (overdraft not allowed)")
)

// Entity is the single unified domain & GORM model for the `accounts` table.
type Entity struct {
	ID             string    `json:"id" gorm:"column:id;primaryKey"`
	TenantID       string    `json:"tenant_id" gorm:"column:tenant_id"`
	Code           string    `json:"code" gorm:"column:code"`
	AssetCode      string    `json:"asset_code" gorm:"column:asset_code"`
	AccountType    Type      `json:"account_type" gorm:"column:account_type"`
	NormalBalance  Direction `json:"normal_balance" gorm:"column:normal_balance"`
	AllowOverdraft bool      `json:"allow_overdraft" gorm:"column:allow_overdraft"`
	Status         string    `json:"status" gorm:"column:status"`
	CreatedAt      time.Time `json:"created_at" gorm:"column:created_at"`
}

func (Entity) TableName() string { return "accounts" }

// Balance is the single unified domain & GORM model for the `account_balances` table.
type Balance struct {
	AccountID     string       `json:"account_id" gorm:"column:account_id;primaryKey"`
	AssetCode     string       `json:"asset_code,omitempty" gorm:"-"`
	PostedBalance types.BigInt `json:"posted_balance" gorm:"column:posted_balance;type:numeric(38,0)"`
	PendingDebit  types.BigInt `json:"pending_debit" gorm:"column:pending_debit;type:numeric(38,0)"`
	PendingCredit types.BigInt `json:"pending_credit" gorm:"column:pending_credit;type:numeric(38,0)"`
	Version       int64        `json:"version" gorm:"column:version"`
	UpdatedAt     time.Time    `json:"updated_at" gorm:"column:updated_at"`
}

func (Balance) TableName() string { return "account_balances" }

// CreateInput is the domain input for creating an account.
type CreateInput struct {
	TenantID       string
	Code           string
	AssetCode      string
	AccountType    Type
	AllowOverdraft bool
}
