package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ndhaka007/payments/internal/store"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// GORM persistence models (kept internal to repo_gorm.go so domain models stay clean).
type accountRow struct {
	ID             string    `gorm:"column:id;primaryKey"`
	TenantID       string    `gorm:"column:tenant_id"`
	Code           string    `gorm:"column:code"`
	AssetCode      string    `gorm:"column:asset_code"`
	AccountType    string    `gorm:"column:account_type"`
	NormalBalance  string    `gorm:"column:normal_balance"`
	AllowOverdraft bool      `gorm:"column:allow_overdraft"`
	Status         string    `gorm:"column:status"`
	CreatedAt      time.Time `gorm:"column:created_at"`
}

func (accountRow) TableName() string { return "accounts" }

type balanceRow struct {
	AccountID     string    `gorm:"column:account_id;primaryKey"`
	PostedBalance string    `gorm:"column:posted_balance"`
	PendingDebit  string    `gorm:"column:pending_debit"`
	PendingCredit string    `gorm:"column:pending_credit"`
	Version       int64     `gorm:"column:version"`
	UpdatedAt     time.Time `gorm:"column:updated_at"`
}

func (balanceRow) TableName() string { return "account_balances" }

type journalEntryRow struct {
	ID              string    `gorm:"column:id;primaryKey"`
	TenantID        string    `gorm:"column:tenant_id"`
	PaymentID       *string   `gorm:"column:payment_id"`
	PaymentLegID    *string   `gorm:"column:payment_leg_id"`
	IdempotencyKey  string    `gorm:"column:idempotency_key"`
	ReferenceType   string    `gorm:"column:reference_type"`
	ReferenceID     string    `gorm:"column:reference_id"`
	ReversesEntryID *string   `gorm:"column:reverses_entry_id"`
	Description     string    `gorm:"column:description"`
	Metadata        []byte    `gorm:"column:metadata;type:jsonb"`
	PostedAt        time.Time `gorm:"column:posted_at"`
}

func (journalEntryRow) TableName() string { return "journal_entries" }

type postingRow struct {
	ID             string    `gorm:"column:id;primaryKey"`
	JournalEntryID string    `gorm:"column:journal_entry_id"`
	AccountID      string    `gorm:"column:account_id"`
	AssetCode      string    `gorm:"column:asset_code"`
	Direction      string    `gorm:"column:direction"`
	Amount         string    `gorm:"column:amount"`
	CreatedAt      time.Time `gorm:"column:created_at"`
}

func (postingRow) TableName() string { return "postings" }

// GormRepository implements ledger.Repository backed by GORM + PostgreSQL.
type GormRepository struct {
	db *gorm.DB
}

func NewGormRepository(db *gorm.DB) *GormRepository {
	return &GormRepository{db: db}
}

func (r *GormRepository) CreateAccount(ctx context.Context, acc Account) error {
	db := store.DB(ctx, r.db)
	row := accountRow{
		ID:             acc.ID,
		TenantID:       acc.TenantID,
		Code:           acc.Code,
		AssetCode:      acc.AssetCode,
		AccountType:    string(acc.AccountType),
		NormalBalance:  string(acc.NormalBalance),
		AllowOverdraft: acc.AllowOverdraft,
		Status:         acc.Status,
	}
	if err := db.Create(&row).Error; err != nil {
		return fmt.Errorf("gorm.CreateAccount: %w", err)
	}
	bal := balanceRow{
		AccountID:     acc.ID,
		PostedBalance: "0",
		PendingDebit:  "0",
		PendingCredit: "0",
	}
	if err := db.Create(&bal).Error; err != nil {
		return fmt.Errorf("gorm.CreateAccount init balance: %w", err)
	}
	return nil
}

func (r *GormRepository) GetAccount(ctx context.Context, accountID string) (Account, error) {
	db := store.DB(ctx, r.db)
	var row accountRow
	err := db.Where("id = ?", accountID).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Account{}, ErrAccountNotFound
	}
	if err != nil {
		return Account{}, err
	}
	return toDomainAccount(row), nil
}

func (r *GormRepository) GetAccountByCode(ctx context.Context, tenantID, code string) (Account, error) {
	db := store.DB(ctx, r.db)
	var row accountRow
	err := db.Where("tenant_id = ? AND code = ?", tenantID, code).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Account{}, ErrAccountNotFound
	}
	if err != nil {
		return Account{}, err
	}
	return toDomainAccount(row), nil
}

func (r *GormRepository) GetBalance(ctx context.Context, accountID string) (Balance, error) {
	db := store.DB(ctx, r.db)
	var row balanceRow
	err := db.Where("account_id = ?", accountID).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Balance{}, ErrAccountNotFound
	}
	if err != nil {
		return Balance{}, err
	}
	acc, err := r.GetAccount(ctx, accountID)
	if err != nil {
		return Balance{}, err
	}
	return Balance{
		AccountID:     row.AccountID,
		AssetCode:     acc.AssetCode,
		PostedBalance: parseBigInt(row.PostedBalance),
		PendingDebit:  parseBigInt(row.PendingDebit),
		PendingCredit: parseBigInt(row.PendingCredit),
		Version:       row.Version,
		UpdatedAt:     row.UpdatedAt,
	}, nil
}

// LockAccountsAndBalances acquires row-level FOR UPDATE locks in ascending account_id order
// using GORM's clause.Locking to guarantee deadlock-free concurrent postings.
func (r *GormRepository) LockAccountsAndBalances(ctx context.Context, sortedAccountIDs []string) (map[string]Account, map[string]Balance, error) {
	db := store.DB(ctx, r.db)

	var balRows []balanceRow
	if err := db.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("account_id IN ?", sortedAccountIDs).
		Order("account_id ASC").
		Find(&balRows).Error; err != nil {
		return nil, nil, fmt.Errorf("gorm.LockAccountsAndBalances balances: %w", err)
	}

	var accRows []accountRow
	if err := db.Where("id IN ?", sortedAccountIDs).Find(&accRows).Error; err != nil {
		return nil, nil, fmt.Errorf("gorm.LockAccountsAndBalances accounts: %w", err)
	}

	accounts := make(map[string]Account, len(accRows))
	for _, a := range accRows {
		accounts[a.ID] = toDomainAccount(a)
	}
	balances := make(map[string]Balance, len(balRows))
	for _, b := range balRows {
		asset := ""
		if a, ok := accounts[b.AccountID]; ok {
			asset = a.AssetCode
		}
		balances[b.AccountID] = Balance{
			AccountID:     b.AccountID,
			AssetCode:     asset,
			PostedBalance: parseBigInt(b.PostedBalance),
			PendingDebit:  parseBigInt(b.PendingDebit),
			PendingCredit: parseBigInt(b.PendingCredit),
			Version:       b.Version,
			UpdatedAt:     b.UpdatedAt,
		}
	}
	return accounts, balances, nil
}

func (r *GormRepository) FindJournalByIdempotencyKey(ctx context.Context, tenantID, key string) (*JournalEntry, error) {
	db := store.DB(ctx, r.db)
	var row journalEntryRow
	err := db.Where("tenant_id = ? AND idempotency_key = ?", tenantID, key).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return r.hydrateJournal(ctx, row)
}

func (r *GormRepository) GetJournalEntry(ctx context.Context, entryID string) (*JournalEntry, error) {
	db := store.DB(ctx, r.db)
	var row journalEntryRow
	err := db.Where("id = ?", entryID).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return r.hydrateJournal(ctx, row)
}

func (r *GormRepository) hydrateJournal(ctx context.Context, row journalEntryRow) (*JournalEntry, error) {
	db := store.DB(ctx, r.db)
	var pRows []postingRow
	if err := db.Where("journal_entry_id = ?", row.ID).Find(&pRows).Error; err != nil {
		return nil, err
	}
	var meta map[string]any
	_ = json.Unmarshal(row.Metadata, &meta)
	postings := make([]Posting, 0, len(pRows))
	for _, p := range pRows {
		postings = append(postings, Posting{
			ID:             p.ID,
			JournalEntryID: p.JournalEntryID,
			AccountID:      p.AccountID,
			AssetCode:      p.AssetCode,
			Direction:      Direction(p.Direction),
			Amount:         parseBigInt(p.Amount),
			CreatedAt:      p.CreatedAt,
		})
	}
	return &JournalEntry{
		ID:              row.ID,
		TenantID:        row.TenantID,
		PaymentID:       row.PaymentID,
		PaymentLegID:    row.PaymentLegID,
		IdempotencyKey:  row.IdempotencyKey,
		ReferenceType:   row.ReferenceType,
		ReferenceID:     row.ReferenceID,
		ReversesEntryID: row.ReversesEntryID,
		Description:     row.Description,
		Metadata:        meta,
		PostedAt:        row.PostedAt,
		Postings:        postings,
	}, nil
}

func (r *GormRepository) InsertJournalEntry(ctx context.Context, entry JournalEntry) error {
	db := store.DB(ctx, r.db)
	metaRaw, _ := json.Marshal(entry.Metadata)
	if len(metaRaw) == 0 || string(metaRaw) == "null" {
		metaRaw = []byte("{}")
	}

	jRow := journalEntryRow{
		ID:              entry.ID,
		TenantID:        entry.TenantID,
		PaymentID:       entry.PaymentID,
		PaymentLegID:    entry.PaymentLegID,
		IdempotencyKey:  entry.IdempotencyKey,
		ReferenceType:   entry.ReferenceType,
		ReferenceID:     entry.ReferenceID,
		ReversesEntryID: entry.ReversesEntryID,
		Description:     entry.Description,
		Metadata:        metaRaw,
	}
	if err := db.Create(&jRow).Error; err != nil {
		return fmt.Errorf("gorm.InsertJournalEntry: %w", err)
	}

	pRows := make([]postingRow, 0, len(entry.Postings))
	for _, p := range entry.Postings {
		pRows = append(pRows, postingRow{
			ID:             p.ID,
			JournalEntryID: entry.ID,
			AccountID:      p.AccountID,
			AssetCode:      p.AssetCode,
			Direction:      string(p.Direction),
			Amount:         p.Amount.String(),
		})
	}
	if err := db.Create(&pRows).Error; err != nil {
		return fmt.Errorf("gorm.InsertPostings: %w", err)
	}
	return nil
}

func (r *GormRepository) UpdateAccountBalance(ctx context.Context, accountID string, newPosted *big.Int) error {
	db := store.DB(ctx, r.db)
	return db.Model(&balanceRow{}).
		Where("account_id = ?", accountID).
		Updates(map[string]any{
			"posted_balance": newPosted.String(),
			"version":        gorm.Expr("version + 1"),
			"updated_at":     time.Now().UTC(),
		}).Error
}

func toDomainAccount(r accountRow) Account {
	return Account{
		ID:             r.ID,
		TenantID:       r.TenantID,
		Code:           r.Code,
		AssetCode:      r.AssetCode,
		AccountType:    AccountType(r.AccountType),
		NormalBalance:  Direction(r.NormalBalance),
		AllowOverdraft: r.AllowOverdraft,
		Status:         r.Status,
		CreatedAt:      r.CreatedAt,
	}
}

func parseBigInt(s string) *big.Int {
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return big.NewInt(0)
	}
	return v
}
