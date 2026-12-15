package legs

import (
	"context"
	"time"

	"github.com/ndhaka007/payments/internal/store"
	"gorm.io/gorm"
)

//go:generate mockgen -source=repo.go -destination=mocks/mock_repo.go -package=mocks

// Repository owns persistence strictly for the payment_legs table (SRP).
type Repository interface {
	Create(ctx context.Context, leg Entity) error
	UpdateStatus(ctx context.Context, legID, status, railTxID, failureCode string) error
	ListByPaymentID(ctx context.Context, paymentID string) ([]Entity, error)
	FindByExternalRef(ctx context.Context, externalRef string) (Entity, error)
	ListByStatus(ctx context.Context, status string, limit int) ([]Entity, error)
}

type Repo struct {
	db *gorm.DB
}

func NewRepo(db *gorm.DB) *Repo {
	return &Repo{db: db}
}

func (r *Repo) Create(ctx context.Context, leg Entity) error {
	return store.DB(ctx, r.db).Create(&leg).Error
}

func (r *Repo) UpdateStatus(ctx context.Context, legID, status, railTxID, failureCode string) error {
	db := store.DB(ctx, r.db)
	updates := map[string]any{
		"status":     status,
		"updated_at": time.Now().UTC(),
	}
	if railTxID != "" {
		updates["rail_tx_id"] = railTxID
	}
	if failureCode != "" {
		updates["failure_code"] = failureCode
	}
	return db.Model(&Entity{}).Where("id = ?", legID).Updates(updates).Error
}

func (r *Repo) ListByPaymentID(ctx context.Context, paymentID string) ([]Entity, error) {
	db := store.DB(ctx, r.db)
	var out []Entity
	if err := db.Where("payment_id = ?", paymentID).Order("leg_index ASC").Find(&out).Error; err != nil {
		return nil, err
	}
	return out, nil
}

func (r *Repo) FindByExternalRef(ctx context.Context, externalRef string) (Entity, error) {
	var leg Entity
	err := store.DB(ctx, r.db).Where("external_ref = ?", externalRef).First(&leg).Error
	return leg, err
}

func (r *Repo) ListByStatus(ctx context.Context, status string, limit int) ([]Entity, error) {
	var out []Entity
	err := store.DB(ctx, r.db).Where("status = ?", status).Order("created_at ASC").Limit(limit).Find(&out).Error
	return out, err
}
