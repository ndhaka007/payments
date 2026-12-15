package payment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/id"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrPaymentNotFound    = errors.New("payment: not found")
	ErrOptimisticLockFail = errors.New("payment: concurrent modification detected")
)

//go:generate mockgen -source=repo_gorm.go -destination=mocks/mock_repository.go -package=mocks

// Repository abstracts persistence for payments, legs, status history, and inbox deduplication.
type Repository interface {
	CreatePayment(ctx context.Context, p Payment) error
	GetPayment(ctx context.Context, paymentID string) (Payment, error)
	UpdatePaymentStatus(ctx context.Context, paymentID string, from, to Status, expectedVersion int64, railID, reason string) (int64, error)
	CreateLeg(ctx context.Context, leg Leg) error
	UpdateLeg(ctx context.Context, legID, status, railTxID, failureCode string) error
	ListLegs(ctx context.Context, paymentID string) ([]Leg, error)
	RecordInboxEvent(ctx context.Context, railID, providerEventID string) (inserted bool, err error)
}

type paymentRow struct {
	ID              string    `gorm:"column:id;primaryKey"`
	TenantID        string    `gorm:"column:tenant_id"`
	IdempotencyKey  string    `gorm:"column:idempotency_key"`
	SourceAccountID string    `gorm:"column:source_account_id"`
	SourceAsset     string    `gorm:"column:source_asset"`
	SourceAmount    string    `gorm:"column:source_amount"`
	DestAsset       string    `gorm:"column:dest_asset"`
	DestAmount      string    `gorm:"column:dest_amount"`
	DestRailID      string    `gorm:"column:dest_rail_id"`
	DestDetails     []byte    `gorm:"column:dest_details;type:jsonb"`
	QuoteID         *string   `gorm:"column:quote_id"`
	Status          string    `gorm:"column:status"`
	FailureReason   *string   `gorm:"column:failure_reason"`
	Version         int64     `gorm:"column:version"`
	Metadata        []byte    `gorm:"column:metadata;type:jsonb"`
	CreatedAt       time.Time `gorm:"column:created_at"`
	UpdatedAt       time.Time `gorm:"column:updated_at"`
}

func (paymentRow) TableName() string { return "payments" }

type legRow struct {
	ID          string    `gorm:"column:id;primaryKey"`
	PaymentID   string    `gorm:"column:payment_id"`
	LegIndex    int       `gorm:"column:leg_index"`
	LegType     string    `gorm:"column:leg_type"`
	RailID      string    `gorm:"column:rail_id"`
	ExternalRef string    `gorm:"column:external_ref"`
	RailTxID    string    `gorm:"column:rail_tx_id"`
	RedirectURL string    `gorm:"column:redirect_url"`
	AssetCode   string    `gorm:"column:asset_code"`
	Amount      string    `gorm:"column:amount"`
	Status      string    `gorm:"column:status"`
	FailureCode string    `gorm:"column:failure_code"`
	CreatedAt   time.Time `gorm:"column:created_at"`
	UpdatedAt   time.Time `gorm:"column:updated_at"`
}

func (legRow) TableName() string { return "payment_legs" }

type statusHistoryRow struct {
	ID         string    `gorm:"column:id;primaryKey"`
	PaymentID  string    `gorm:"column:payment_id"`
	FromStatus *string   `gorm:"column:from_status"`
	ToStatus   string    `gorm:"column:to_status"`
	Reason     string    `gorm:"column:reason"`
	CreatedAt  time.Time `gorm:"column:created_at"`
}

func (statusHistoryRow) TableName() string { return "payment_status_history" }

type inboxRow struct {
	RailID      string    `gorm:"column:rail_id;primaryKey"`
	ProviderID  string    `gorm:"column:provider_id;primaryKey"`
	ProcessedAt time.Time `gorm:"column:processed_at"`
}

func (inboxRow) TableName() string { return "inbox_events" }

// GormRepository implements payment.Repository over GORM + PostgreSQL.
type GormRepository struct {
	db *gorm.DB
}

func NewGormRepository(db *gorm.DB) *GormRepository {
	return &GormRepository{db: db}
}

func (r *GormRepository) CreatePayment(ctx context.Context, p Payment) error {
	db := store.DB(ctx, r.db)
	destRaw, _ := json.Marshal(p.DestDetails)
	metaRaw, _ := json.Marshal(p.Metadata)
	if len(metaRaw) == 0 || string(metaRaw) == "null" {
		metaRaw = []byte("{}")
	}

	row := paymentRow{
		ID:              p.ID,
		TenantID:        p.TenantID,
		IdempotencyKey:  p.IdempotencyKey,
		SourceAccountID: p.SourceAccountID,
		SourceAsset:     p.SourceAsset,
		SourceAmount:    p.SourceAmount.String(),
		DestAsset:       p.DestAsset,
		DestAmount:      p.DestAmount.String(),
		DestRailID:      p.DestRailID,
		DestDetails:     destRaw,
		QuoteID:         p.QuoteID,
		Status:          string(p.Status),
		Metadata:        metaRaw,
	}
	if err := db.Create(&row).Error; err != nil {
		return fmt.Errorf("gorm.CreatePayment: %w", err)
	}

	return db.Create(&statusHistoryRow{
		ID:        id.NewHistory(),
		PaymentID: p.ID,
		ToStatus:  string(p.Status),
		Reason:    "payment created",
	}).Error
}

func (r *GormRepository) GetPayment(ctx context.Context, paymentID string) (Payment, error) {
	db := store.DB(ctx, r.db)
	var row paymentRow
	err := db.Where("id = ?", paymentID).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Payment{}, ErrPaymentNotFound
	}
	if err != nil {
		return Payment{}, err
	}

	p := Payment{
		ID:              row.ID,
		TenantID:        row.TenantID,
		IdempotencyKey:  row.IdempotencyKey,
		SourceAccountID: row.SourceAccountID,
		SourceAsset:     row.SourceAsset,
		SourceAmount:    parseBig(row.SourceAmount),
		DestAsset:       row.DestAsset,
		DestAmount:      parseBig(row.DestAmount),
		DestRailID:      row.DestRailID,
		QuoteID:         row.QuoteID,
		Status:          Status(row.Status),
		Version:         row.Version,
		CreatedAt:       row.CreatedAt,
		UpdatedAt:       row.UpdatedAt,
	}
	if row.FailureReason != nil {
		p.FailureReason = *row.FailureReason
	}
	_ = json.Unmarshal(row.DestDetails, &p.DestDetails)
	_ = json.Unmarshal(row.Metadata, &p.Metadata)

	p.Legs, err = r.ListLegs(ctx, p.ID)
	return p, err
}

func (r *GormRepository) UpdatePaymentStatus(ctx context.Context, paymentID string, from, to Status, expectedVersion int64, railID, reason string) (int64, error) {
	if err := ValidateTransition(from, to); err != nil {
		return expectedVersion, err
	}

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

	res := db.Model(&paymentRow{}).
		Where("id = ? AND version = ?", paymentID, expectedVersion).
		Updates(updates)
	if res.Error != nil {
		return expectedVersion, res.Error
	}
	if res.RowsAffected == 0 {
		return expectedVersion, ErrOptimisticLockFail
	}

	fromStr := string(from)
	err := db.Create(&statusHistoryRow{
		ID:         id.NewHistory(),
		PaymentID:  paymentID,
		FromStatus: &fromStr,
		ToStatus:   string(to),
		Reason:     reason,
	}).Error
	return expectedVersion + 1, err
}

func (r *GormRepository) CreateLeg(ctx context.Context, leg Leg) error {
	db := store.DB(ctx, r.db)
	return db.Create(&legRow{
		ID:          leg.ID,
		PaymentID:   leg.PaymentID,
		LegIndex:    leg.LegIndex,
		LegType:     leg.LegType,
		RailID:      leg.RailID,
		ExternalRef: leg.ExternalRef,
		RailTxID:    leg.RailTxID,
		RedirectURL: leg.RedirectURL,
		AssetCode:   leg.AssetCode,
		Amount:      leg.Amount.String(),
		Status:      leg.Status,
	}).Error
}

func (r *GormRepository) UpdateLeg(ctx context.Context, legID, status, railTxID, failureCode string) error {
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
	return db.Model(&legRow{}).Where("id = ?", legID).Updates(updates).Error
}

func (r *GormRepository) ListLegs(ctx context.Context, paymentID string) ([]Leg, error) {
	db := store.DB(ctx, r.db)
	var rows []legRow
	if err := db.Where("payment_id = ?", paymentID).Order("leg_index ASC").Find(&rows).Error; err != nil {
		return nil, err
	}
	legs := make([]Leg, 0, len(rows))
	for _, l := range rows {
		legs = append(legs, Leg{
			ID:          l.ID,
			PaymentID:   l.PaymentID,
			LegIndex:    l.LegIndex,
			LegType:     l.LegType,
			RailID:      l.RailID,
			ExternalRef: l.ExternalRef,
			RailTxID:    l.RailTxID,
			RedirectURL: l.RedirectURL,
			AssetCode:   l.AssetCode,
			Amount:      parseBig(l.Amount),
			Status:      l.Status,
			FailureCode: l.FailureCode,
			CreatedAt:   l.CreatedAt,
			UpdatedAt:   l.UpdatedAt,
		})
	}
	return legs, nil
}

func (r *GormRepository) RecordInboxEvent(ctx context.Context, railID, providerEventID string) (bool, error) {
	db := store.DB(ctx, r.db)
	res := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&inboxRow{
		RailID:     railID,
		ProviderID: providerEventID,
	})
	return res.RowsAffected == 1, res.Error
}

func parseBig(s string) *big.Int {
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return big.NewInt(0)
	}
	return v
}
