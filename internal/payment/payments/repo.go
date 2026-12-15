package payments

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ndhaka007/payments/internal/store"
	"gorm.io/gorm"
)

//go:generate mockgen -source=repo.go -destination=mocks/mock_repo.go -package=mocks

// Repository owns persistence strictly for the payments table (SRP).
type Repository interface {
	Create(ctx context.Context, p Entity) error
	GetByID(ctx context.Context, paymentID string) (Entity, error)
	UpdateStatus(ctx context.Context, paymentID string, to Status, expectedVersion int64, railID, reason string) (int64, error)
}

type Repo struct {
	db *gorm.DB
}

func NewRepo(db *gorm.DB) *Repo {
	return &Repo{db: db}
}

func (r *Repo) Create(ctx context.Context, p Entity) error {
	db := store.DB(ctx, r.db)
	if err := db.Create(&p).Error; err != nil {
		return fmt.Errorf("payments.Repo.Create: %w", err)
	}
	return nil
}

func (r *Repo) GetByID(ctx context.Context, paymentID string) (Entity, error) {
	db := store.DB(ctx, r.db)
	var p Entity
	err := db.Where("id = ?", paymentID).First(&p).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Entity{}, ErrNotFound
	}
	return p, err
}

func (r *Repo) UpdateStatus(ctx context.Context, paymentID string, to Status, expectedVersion int64, railID, reason string) (int64, error) {
	db := store.DB(ctx, r.db)
	updates := map[string]any{
		"status":     string(to),
		"version":    gorm.Expr("version + 1"),
		"updated_at": time.Now().UTC(),
	}
	if railID != "" {
		updates["dest_rail_id"] = railID
	}
	if reason != "" {
		updates["failure_reason"] = reason
	}

	res := db.Model(&Entity{}).
		Where("id = ? AND version = ?", paymentID, expectedVersion).
		Updates(updates)
	if res.Error != nil {
		return expectedVersion, res.Error
	}
	if res.RowsAffected == 0 {
		return expectedVersion, ErrOptimisticLockFail
	}
	return expectedVersion + 1, nil
}
