package posting

import (
	"fmt"
	"math/big"

	"github.com/ndhaka007/payments/internal/ledger/account"
)

// ValidateBalanced enforces the fundamental double-entry bookkeeping invariant:
// for every asset involved, SUM(DEBIT) == SUM(CREDIT).
func ValidateBalanced(reqs []Request) error {
	if len(reqs) < 2 {
		return ErrEmptyPostings
	}

	totals := make(map[string]*big.Int)
	for _, p := range reqs {
		if p.Amount == nil || p.Amount.Sign() <= 0 {
			return fmt.Errorf("%w: account=%s", ErrInvalidAmount, p.AccountID)
		}
		if _, ok := totals[p.AssetCode]; !ok {
			totals[p.AssetCode] = big.NewInt(0)
		}
		switch p.Direction {
		case account.DirectionDebit:
			totals[p.AssetCode].Add(totals[p.AssetCode], p.Amount)
		case account.DirectionCredit:
			totals[p.AssetCode].Sub(totals[p.AssetCode], p.Amount)
		default:
			return fmt.Errorf("posting: invalid direction %q", p.Direction)
		}
	}

	for asset, net := range totals {
		if net.Sign() != 0 {
			return fmt.Errorf("%w: asset=%s net_imbalance=%s", ErrUnbalancedEntry, asset, net.String())
		}
	}
	return nil
}
