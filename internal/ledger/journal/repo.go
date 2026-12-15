package journal

import (
	"context"
	"errors"
	"fmt"

	"github.com/ndhaka007/payments/internal/store"
	"gorm.io/gorm"
)

//go:generate mockgen -source=repo.go -destination=mocks/mock_repo.go -package=mocks

// Repository owns persistence strictly for the journal_entries table.
type Repository interface {
	Create(ctx context.Context, entry Entity) error
	GetByID(ctx context.Context, entryID string) (*Entity, error)
	FindByIdempotencyKey(ctx context.Context, tenantID, key string) (*Entity, error)
	FindByPaymentAndType(ctx context.Context, paymentID, referenceType string) (*Entity, error)
}

type Repo struct {
	db *gorm.DB
}

func NewRepo(db *gorm.DB) *Repo {
	return &Repo{db: db}
}

func (r *Repo) Create(ctx context.Context, entry Entity) error {
	db := store.DB(ctx, r.db)
	if err := db.Create(&entry).Error; err != nil {
		return fmt.Errorf("journal.Repo.Create: %w", err)
	}
	return nil
}

func (r *Repo) GetByID(ctx context.Context, entryID string) (*Entity, error) {
	db := store.DB(ctx, r.db)
	var entry Entity
	err := db.Where("id = ?", entryID).First(&entry).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &entry, nil
}

func (r *Repo) FindByIdempotencyKey(ctx context.Context, tenantID, key string) (*Entity, error) {
	db := store.DB(ctx, r.db)
	var entry Entity
	err := db.Where("tenant_id = ? AND idempotency_key = ?", tenantID, key).First(&entry).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &entry, nil
}

func (r *Repo) FindByPaymentAndType(ctx context.Context, paymentID, referenceType string) (*Entity, error) {
	db := store.DB(ctx, r.db)
	var entry Entity
	err := db.Where("payment_id = ? AND reference_type = ?", paymentID, referenceType).Order("posted_at DESC").First(&entry).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &entry, nil
}
