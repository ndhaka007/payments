package account

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/types"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

//go:generate mockgen -source=repo.go -destination=mocks/mock_repo.go -package=mocks

// Repository owns persistence strictly for the accounts & account_balances tables.
type Repository interface {
	Create(ctx context.Context, acc Entity) error
	GetByID(ctx context.Context, accountID string) (Entity, error)
	GetByCode(ctx context.Context, tenantID, code string) (Entity, error)
	GetBalance(ctx context.Context, accountID string) (Balance, error)
	GetTotalBalanceByPrefix(ctx context.Context, tenantID, codePrefix string) (*big.Int, error)
	ListByPrefix(ctx context.Context, tenantID, codePrefix string) ([]Entity, error)
	LockForUpdate(ctx context.Context, sortedAccountIDs []string) (map[string]Entity, map[string]Balance, error)
	UpdateBalance(ctx context.Context, accountID string, newPosted *big.Int) error
}

type Repo struct {
	db *gorm.DB
}

func NewRepo(db *gorm.DB) *Repo {
	return &Repo{db: db}
}

func (r *Repo) Create(ctx context.Context, acc Entity) error {
	db := store.DB(ctx, r.db)
	if err := db.Create(&acc).Error; err != nil {
		return fmt.Errorf("account.Repo.Create: %w", err)
	}
	bal := Balance{
		AccountID:     acc.ID,
		PostedBalance: types.NewBigInt(0),
		PendingDebit:  types.NewBigInt(0),
		PendingCredit: types.NewBigInt(0),
	}
	if err := db.Create(&bal).Error; err != nil {
		return fmt.Errorf("account.Repo.Create balance: %w", err)
	}
	return nil
}

func (r *Repo) GetByID(ctx context.Context, accountID string) (Entity, error) {
	db := store.DB(ctx, r.db)
	var acc Entity
	err := db.Where("id = ?", accountID).First(&acc).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Entity{}, ErrNotFound
	}
	return acc, err
}

func (r *Repo) GetByCode(ctx context.Context, tenantID, code string) (Entity, error) {
	db := store.DB(ctx, r.db)
	var acc Entity
	err := db.Where("tenant_id = ? AND code = ?", tenantID, code).First(&acc).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Entity{}, ErrNotFound
	}
	return acc, err
}

func (r *Repo) GetBalance(ctx context.Context, accountID string) (Balance, error) {
	db := store.DB(ctx, r.db)
	var bal Balance
	err := db.Where("account_id = ?", accountID).First(&bal).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Balance{}, ErrNotFound
	}
	if err != nil {
		return Balance{}, err
	}
	acc, err := r.GetByID(ctx, accountID)
	if err != nil {
		return Balance{}, err
	}
	bal.AssetCode = acc.AssetCode
	return bal, nil
}

// GetTotalBalanceByPrefix sums posted_balance across all striped shards matching codePrefix
// (e.g. "fees:revenue:USD:shard_") for reporting & reconciliation rollups.
func (r *Repo) GetTotalBalanceByPrefix(ctx context.Context, tenantID, codePrefix string) (*big.Int, error) {
	var totalStr string
	err := store.DB(ctx, r.db).Raw(`
		SELECT COALESCE(SUM(b.posted_balance), 0)::text
		FROM account_balances b
		JOIN accounts a ON a.id = b.account_id
		WHERE a.tenant_id = ? AND a.code LIKE ?
	`, tenantID, codePrefix+"%").Scan(&totalStr).Error
	if err != nil {
		return nil, err
	}
	v, ok := new(big.Int).SetString(totalStr, 10)
	if !ok {
		return big.NewInt(0), nil
	}
	return v, nil
}

func (r *Repo) ListByPrefix(ctx context.Context, tenantID, codePrefix string) ([]Entity, error) {
	var out []Entity
	err := store.DB(ctx, r.db).
		Where("tenant_id = ? AND code LIKE ?", tenantID, codePrefix+"%").
		Order("id ASC").
		Find(&out).Error
	return out, err
}

func (r *Repo) LockForUpdate(ctx context.Context, sortedAccountIDs []string) (map[string]Entity, map[string]Balance, error) {
	db := store.DB(ctx, r.db)
	var balRows []Balance
	if err := db.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("account_id IN ?", sortedAccountIDs).
		Order("account_id ASC").
		Find(&balRows).Error; err != nil {
		return nil, nil, err
	}
	var accRows []Entity
	if err := db.Where("id IN ?", sortedAccountIDs).Find(&accRows).Error; err != nil {
		return nil, nil, err
	}

	accs := make(map[string]Entity, len(accRows))
	for _, a := range accRows {
		accs[a.ID] = a
	}
	bals := make(map[string]Balance, len(balRows))
	for _, b := range balRows {
		if a, ok := accs[b.AccountID]; ok {
			b.AssetCode = a.AssetCode
		}
		bals[b.AccountID] = b
	}
	return accs, bals, nil
}

func (r *Repo) UpdateBalance(ctx context.Context, accountID string, newPosted *big.Int) error {
	db := store.DB(ctx, r.db)
	return db.Model(&Balance{}).
		Where("account_id = ?", accountID).
		Updates(map[string]any{
			"posted_balance": newPosted.String(),
			"version":        gorm.Expr("version + 1"),
			"updated_at":     time.Now().UTC(),
		}).Error
}
