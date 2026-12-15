package legs

import "context"

// Core encapsulates business logic strictly for payment_legs.
type Core struct {
	repo Repository
}

func NewCore(repo Repository) *Core {
	return &Core{repo: repo}
}

func (c *Core) Create(ctx context.Context, leg Entity) error {
	if err := leg.Validate(); err != nil {
		return err
	}
	return c.repo.Create(ctx, leg)
}

func (c *Core) UpdateStatus(ctx context.Context, legID, status, railTxID, failureCode string) error {
	return c.repo.UpdateStatus(ctx, legID, status, railTxID, failureCode)
}

func (c *Core) ListByPaymentID(ctx context.Context, paymentID string) ([]Entity, error) {
	return c.repo.ListByPaymentID(ctx, paymentID)
}

func (c *Core) FindByExternalRef(ctx context.Context, externalRef string) (Entity, error) {
	return c.repo.FindByExternalRef(ctx, externalRef)
}

func (c *Core) ListByStatus(ctx context.Context, status string, limit int) ([]Entity, error) {
	return c.repo.ListByStatus(ctx, status, limit)
}
