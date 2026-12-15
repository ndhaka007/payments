package history

import (
	"context"

	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/id"
	"gorm.io/gorm"
)

//go:generate mockgen -source=repo.go -destination=mocks/mock_repo.go -package=mocks

// Repository owns persistence strictly for payment_status_history (SRP).
type Repository interface {
	Record(ctx context.Context, paymentID string, from *string, to, reason string) error
}

type Repo struct {
	db *gorm.DB
}

func NewRepo(db *gorm.DB) *Repo {
	return &Repo{db: db}
}

func (r *Repo) Record(ctx context.Context, paymentID string, from *string, to, reason string) error {
	return store.DB(ctx, r.db).Create(&Entity{
		ID:         id.NewHistory(),
		PaymentID:  paymentID,
		FromStatus: from,
		ToStatus:   to,
		Reason:     reason,
	}).Error
}
