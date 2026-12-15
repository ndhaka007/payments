package webhook

import (
	"context"
	"time"

	"github.com/ndhaka007/payments/internal/store"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Entity is the single unified domain & GORM model for `inbox_events`.
type Entity struct {
	RailID      string    `gorm:"column:rail_id;primaryKey"`
	ProviderID  string    `gorm:"column:provider_id;primaryKey"`
	ProcessedAt time.Time `gorm:"column:processed_at"`
}

func (Entity) TableName() string { return "inbox_events" }

//go:generate mockgen -source=repo.go -destination=mocks/mock_repo.go -package=mocks

// Repository owns persistence strictly for the inbox_events table (SRP).
type Repository interface {
	RecordOnce(ctx context.Context, railID, providerEventID string) (inserted bool, err error)
}

type Repo struct {
	db *gorm.DB
}

func NewRepo(db *gorm.DB) *Repo {
	return &Repo{db: db}
}

func (r *Repo) RecordOnce(ctx context.Context, railID, providerEventID string) (bool, error) {
	res := store.DB(ctx, r.db).Clauses(clause.OnConflict{DoNothing: true}).Create(&Entity{
		RailID:     railID,
		ProviderID: providerEventID,
	})
	return res.RowsAffected == 1, res.Error
}
