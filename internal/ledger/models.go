package ledger

import (
	"errors"
	"math/big"
	"time"
)

type AccountType string

const (
	AccountTypeAsset     AccountType = "ASSET"
	AccountTypeLiability AccountType = "LIABILITY"
	AccountTypeEquity    AccountType = "EQUITY"
	AccountTypeRevenue   AccountType = "REVENUE"
	AccountTypeExpense   AccountType = "EXPENSE"
)

type Direction string

const (
	DirectionDebit  Direction = "DEBIT"
	DirectionCredit Direction = "CREDIT"
)

// NormalBalanceFor returns the accounting normal balance for a given AccountType.
// Assets and Expenses increase on DEBIT; Liabilities, Equity, and Revenue increase on CREDIT.
func NormalBalanceFor(t AccountType) Direction {
	switch t {
	case AccountTypeAsset, AccountTypeExpense:
		return DirectionDebit
	default:
		return DirectionCredit
	}
}

var (
	ErrUnbalancedEntry      = errors.New("ledger: journal entry debits do not equal credits per asset")
	ErrEmptyPostings        = errors.New("ledger: journal entry requires at least 2 postings")
	ErrInvalidAmount        = errors.New("ledger: posting amount must be strictly positive")
	ErrInsufficientFunds    = errors.New("ledger: insufficient funds (overdraft not allowed)")
	ErrAccountNotFound      = errors.New("ledger: account not found")
	ErrAccountAssetMismatch = errors.New("ledger: posting asset does not match account asset")
	ErrAccountInactive      = errors.New("ledger: account is not active")
)

// Account is a single bucket in the Chart of Accounts.
type Account struct {
	ID             string      `json:"id"`
	TenantID       string      `json:"tenant_id"`
	Code           string      `json:"code"`
	AssetCode      string      `json:"asset_code"`
	AccountType    AccountType `json:"account_type"`
	NormalBalance  Direction   `json:"normal_balance"`
	AllowOverdraft bool        `json:"allow_overdraft"`
	Status         string      `json:"status"`
	CreatedAt      time.Time   `json:"created_at"`
}

// Balance is the materialized O(1) balance row for an account.
type Balance struct {
	AccountID     string    `json:"account_id"`
	AssetCode     string    `json:"asset_code,omitempty"`
	PostedBalance *big.Int  `json:"posted_balance"`
	PendingDebit  *big.Int  `json:"pending_debit"`
	PendingCredit *big.Int  `json:"pending_credit"`
	Version       int64     `json:"version"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// PostingRequest is one debit or credit line submitted to PostJournalEntry.
type PostingRequest struct {
	AccountID string    `json:"account_id"`
	AssetCode string    `json:"asset_code"`
	Direction Direction `json:"direction"`
	Amount    *big.Int  `json:"amount"`
}

// PostJournalRequest describes an atomic, balanced accounting event.
type PostJournalRequest struct {
	TenantID        string           `json:"tenant_id"`
	PaymentID       *string          `json:"payment_id,omitempty"`
	PaymentLegID    *string          `json:"payment_leg_id,omitempty"`
	IdempotencyKey  string           `json:"idempotency_key"`
	ReferenceType   string           `json:"reference_type"`
	ReferenceID     string           `json:"reference_id"`
	ReversesEntryID *string          `json:"reverses_entry_id,omitempty"`
	Description     string           `json:"description"`
	Metadata        map[string]any   `json:"metadata,omitempty"`
	Postings        []PostingRequest `json:"postings"`
}

// JournalEntry is an immutable persisted accounting record.
type JournalEntry struct {
	ID              string         `json:"id"`
	TenantID        string         `json:"tenant_id"`
	PaymentID       *string        `json:"payment_id,omitempty"`
	PaymentLegID    *string        `json:"payment_leg_id,omitempty"`
	IdempotencyKey  string         `json:"idempotency_key"`
	ReferenceType   string         `json:"reference_type"`
	ReferenceID     string         `json:"reference_id"`
	ReversesEntryID *string        `json:"reverses_entry_id,omitempty"`
	Description     string         `json:"description"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	PostedAt        time.Time      `json:"posted_at"`
	Postings        []Posting      `json:"postings"`
}

// Posting is an immutable persisted debit/credit line.
type Posting struct {
	ID             string    `json:"id"`
	JournalEntryID string    `json:"journal_entry_id"`
	AccountID      string    `json:"account_id"`
	AssetCode      string    `json:"asset_code"`
	Direction      Direction `json:"direction"`
	Amount         *big.Int  `json:"amount"`
	CreatedAt      time.Time `json:"created_at"`
}
