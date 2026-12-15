package quote

import (
	"context"
	"errors"
	"fmt"

	"github.com/ndhaka007/payments/internal/store"
	"gorm.io/gorm"
)

//go:generate mockgen -source=repo.go -destination=mocks/mock_repo.go -package=mocks

// Repository owns persistence strictly for the `quotes` table (SRP).
type Repository interface {
	Create(ctx context.Context, q Entity) error
	GetByID(ctx context.Context, quoteID string) (Entity, error)
	MarkConsumed(ctx context.Context, quoteID string) error
}

type Repo struct {
	db *gorm.DB
}

func NewRepo(db *gorm.DB) *Repo {
	return &Repo{db: db}
}

func (r *Repo) Create(ctx context.Context, q Entity) error {
	if err := store.DB(ctx, r.db).Create(&q).Error; err != nil {
		return fmt.Errorf("quote.Repo.Create: %w", err)
	}
	return nil
}

func (r *Repo) GetByID(ctx context.Context, quoteID string) (Entity, error) {
	var q Entity
	err := store.DB(ctx, r.db).Where("id = ?", quoteID).First(&q).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Entity{}, ErrNotFound
	}
	return q, err
}

func (r *Repo) MarkConsumed(ctx context.Context, quoteID string) error {
	res := store.DB(ctx, r.db).Model(&Entity{}).
		Where("id = ? AND status = ? AND expires_at > NOW()", quoteID, "ACTIVE").
		Update("status", "CONSUMED")
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrAlreadyConsumed
	}
	return nil
}
