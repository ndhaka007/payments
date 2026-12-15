package ledger

import (
	"context"
	"fmt"
	"math/big"

	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/pkg/id"
	"go.uber.org/zap"
)

// SweepShardsToMaster implements the Sweep-to-Master pattern for striped hot accounts.
// It reads all non-zero shard sub-accounts matching `baseCode + ":shard_"` and consolidates
// their balances into `baseCode + ":master"` in one atomic, balanced double-entry journal entry.
func (c *Core) SweepShardsToMaster(ctx context.Context, tenantID, baseCode, assetCode string, accType account.Type) (*big.Int, error) {
	shards, err := c.accountRepo.ListByPrefix(ctx, tenantID, baseCode+":shard_")
	if err != nil {
		return nil, err
	}
	if len(shards) == 0 {
		return big.NewInt(0), nil
	}

	masterAcc, err := c.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
		TenantID:       tenantID,
		Code:           baseCode + ":master",
		AssetCode:      assetCode,
		AccountType:    accType,
		AllowOverdraft: true,
	})
	if err != nil {
		return nil, err
	}

	totalSwept := big.NewInt(0)
	var lines []posting.Request

	// Direction that DECREASES a shard and INCREASES master depends on normal balance.
	decreaseDir := account.DirectionDebit
	increaseDir := account.DirectionCredit
	if account.NormalBalanceFor(accType) == account.DirectionDebit {
		decreaseDir = account.DirectionCredit
		increaseDir = account.DirectionDebit
	}

	for _, sh := range shards {
		bal, err := c.accountRepo.GetBalance(ctx, sh.ID)
		if err != nil || bal.PostedBalance.Int == nil || bal.PostedBalance.Sign() <= 0 {
			continue
		}
		amt := new(big.Int).Set(bal.PostedBalance.Int)
		totalSwept.Add(totalSwept, amt)
		lines = append(lines, posting.Request{
			AccountID: sh.ID,
			AssetCode: assetCode,
			Direction: decreaseDir,
			Amount:    amt,
		})
	}

	if totalSwept.Sign() <= 0 {
		return big.NewInt(0), nil
	}

	lines = append(lines, posting.Request{
		AccountID: masterAcc.ID,
		AssetCode: assetCode,
		Direction: increaseDir,
		Amount:    totalSwept,
	})

	_, err = c.Post(ctx, PostRequest{
		TenantID:       tenantID,
		IdempotencyKey: "sweep:" + id.New(""),
		ReferenceType:  "SWEEP",
		ReferenceID:    masterAcc.ID,
		Description:    fmt.Sprintf("Sweep %d shards of %s into master (%s %s)", len(lines)-1, baseCode, totalSwept.String(), assetCode),
		Postings:       lines,
	})
	if err != nil {
		return nil, err
	}

	c.log.Info("swept hot-account shards into master",
		zap.String("base_code", baseCode),
		zap.String("master_id", masterAcc.ID),
		zap.String("total_swept", totalSwept.String()),
		zap.Int("shards_swept", len(lines)-1),
	)
	return totalSwept, nil
}
