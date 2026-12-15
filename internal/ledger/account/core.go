package account

import (
	"context"
	"fmt"

	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

// Core implements Account domain business logic.
type Core struct {
	repo Repository
	tx   store.TxManager
	log  *zap.Logger
}

func NewCore(repo Repository, tx store.TxManager) *Core {
	return &Core{
		repo: repo,
		tx:   tx,
		log:  logger.Default().With(zap.String("component", "account_core")),
	}
}

func (c *Core) Create(ctx context.Context, in CreateInput) (Entity, error) {
	if err := in.Validate(); err != nil {
		return Entity{}, err
	}
	accType := in.AccountType
	if accType == "" {
		accType = TypeLiability
	}

	acc := Entity{
		ID:             id.NewAccount(),
		TenantID:       in.TenantID,
		Code:           in.Code,
		AssetCode:      in.AssetCode,
		AccountType:    accType,
		NormalBalance:  NormalBalanceFor(accType),
		AllowOverdraft: in.AllowOverdraft,
		Status:         "ACTIVE",
	}

	err := c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		return c.repo.Create(txCtx, acc)
	})
	if err != nil {
		return Entity{}, fmt.Errorf("account.Core.Create: %w", err)
	}

	c.log.Info("ledger account created",
		zap.String("account_id", acc.ID),
		zap.String("tenant_id", acc.TenantID),
		zap.String("code", acc.Code),
		zap.String("asset", acc.AssetCode),
	)
	return acc, nil
}

func (c *Core) GetBalance(ctx context.Context, accountID string) (Balance, error) {
	return c.repo.GetBalance(ctx, accountID)
}

func (c *Core) GetOrCreateSystem(ctx context.Context, in CreateInput) (Entity, error) {
	existing, err := c.repo.GetByCode(ctx, in.TenantID, in.Code)
	if err == nil {
		return existing, nil
	}
	created, createErr := c.Create(ctx, in)
	if createErr == nil {
		return created, nil
	}
	// Handle benign concurrent creation race (SQLSTATE 23505): re-fetch the winning row.
	if existing, err := c.repo.GetByCode(ctx, in.TenantID, in.Code); err == nil {
		return existing, nil
	}
	return Entity{}, createErr
}
