package payments

import "context"

// Core encapsulates single-entity business logic for the payments table (validation + FSM).
type Core struct {
	repo Repository
}

func NewCore(repo Repository) *Core {
	return &Core{repo: repo}
}

func (c *Core) Create(ctx context.Context, p Entity) error {
	return c.repo.Create(ctx, p)
}

func (c *Core) GetByID(ctx context.Context, paymentID string) (Entity, error) {
	return c.repo.GetByID(ctx, paymentID)
}

// Transition validates the Finite State Machine rule before updating status with optimistic locking.
func (c *Core) Transition(ctx context.Context, paymentID string, from, to Status, expectedVersion int64, railID, reason string) (int64, error) {
	if err := ValidateTransition(from, to); err != nil {
		return expectedVersion, err
	}
	return c.repo.UpdateStatus(ctx, paymentID, to, expectedVersion, railID, reason)
}
