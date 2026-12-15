package posting

import (
	"context"
	"fmt"

	"github.com/ndhaka007/payments/internal/store"
	"gorm.io/gorm"
)

//go:generate mockgen -source=repo.go -destination=mocks/mock_repo.go -package=mocks

// Repository owns persistence strictly for the postings table.
type Repository interface {
	CreateBatch(ctx context.Context, postings []Entity) error
	ListByJournalID(ctx context.Context, journalEntryID string) ([]Entity, error)
}

type Repo struct {
	db *gorm.DB
}

func NewRepo(db *gorm.DB) *Repo {
	return &Repo{db: db}
}

func (r *Repo) CreateBatch(ctx context.Context, postings []Entity) error {
	db := store.DB(ctx, r.db)
	if err := db.Create(&postings).Error; err != nil {
		return fmt.Errorf("posting.Repo.CreateBatch: %w", err)
	}
	return nil
}

func (r *Repo) ListByJournalID(ctx context.Context, journalEntryID string) ([]Entity, error) {
	db := store.DB(ctx, r.db)
	var out []Entity
	if err := db.Where("journal_entry_id = ?", journalEntryID).Find(&out).Error; err != nil {
		return nil, err
	}
	return out, nil
}
