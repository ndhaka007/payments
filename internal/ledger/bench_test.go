package ledger_test

import (
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

func TestHotAccountShardSweeper(t *testing.T) {
	ctx := context.Background()
	accRepo := newMemAccRepo()
	core := ledger.NewCore(accRepo, newMemJournalRepo(), newMemPostingRepo(), noopTx{})
	tenant := id.NewTenant()

	clearing, _ := core.Accounts.Create(ctx, account.CreateInput{
		TenantID: tenant, Code: "rail:clearing:USD", AssetCode: "USD", AccountType: account.TypeAsset, AllowOverdraft: true,
	})

	// Credit 3 separate fee shards with 100, 200, 300 cents
	for i, amt := range []int64{100, 200, 300} {
		sh, _ := core.Accounts.Create(ctx, account.CreateInput{
			TenantID: tenant, Code: fmt.Sprintf("fees:revenue:USD:shard_%02d", i), AssetCode: "USD", AccountType: account.TypeRevenue,
		})
		_, err := core.Post(ctx, ledger.PostRequest{
			TenantID: tenant, IdempotencyKey: fmt.Sprintf("fee-%d", i), ReferenceType: "FEE", ReferenceID: sh.ID,
			Postings: []posting.Request{
				{AccountID: clearing.ID, AssetCode: "USD", Direction: account.DirectionDebit, Amount: big.NewInt(amt)},
				{AccountID: sh.ID, AssetCode: "USD", Direction: account.DirectionCredit, Amount: big.NewInt(amt)},
			},
		})
		if err != nil {
			t.Fatalf("seed shard %d failed: %v", i, err)
		}
	}

	swept, err := core.SweepShardsToMaster(ctx, tenant, "fees:revenue:USD", "USD", account.TypeRevenue)
	if err != nil || swept.Int64() != 600 {
		t.Fatalf("expected swept 600, got %v (err=%v)", swept, err)
	}

	master, _ := accRepo.GetByCode(ctx, tenant, "fees:revenue:USD:master")
	bal, _ := core.Accounts.GetBalance(ctx, master.ID)
	if bal.PostedBalance.Int64() != 600 {
		t.Fatalf("expected master balance 600, got %s", bal.PostedBalance.String())
	}
}

func BenchmarkLedgerPostDoubleEntry(b *testing.B) {
	// Silence logs during micro-benchmark so we measure pure ledger engine speed
	zap.ReplaceGlobals(zap.NewNop())
	_ = logger.Init("prod", "error")

	ctx := context.Background()
	core := ledger.NewCore(newMemAccRepo(), newMemJournalRepo(), newMemPostingRepo(), noopTx{})
	tenant := id.NewTenant()

	clearing, _ := core.Accounts.Create(ctx, account.CreateInput{
		TenantID: tenant, Code: "rail:bench:USD", AssetCode: "USD", AccountType: account.TypeAsset, AllowOverdraft: true,
	})
	userAcc, _ := core.Accounts.Create(ctx, account.CreateInput{
		TenantID: tenant, Code: "user:bench:USD", AssetCode: "USD", AccountType: account.TypeLiability, AllowOverdraft: true,
	})
	amt := big.NewInt(100)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := core.Post(ctx, ledger.PostRequest{
			TenantID:       tenant,
			IdempotencyKey: fmt.Sprintf("bench-%d", i),
			ReferenceType:  "DEPOSIT",
			ReferenceID:    userAcc.ID,
			Postings: []posting.Request{
				{AccountID: clearing.ID, AssetCode: "USD", Direction: account.DirectionDebit, Amount: amt},
				{AccountID: userAcc.ID, AssetCode: "USD", Direction: account.DirectionCredit, Amount: amt},
			},
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStripedCodeHash(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = account.StripedCode("fees:revenue:USD", "py_9xK2mP7qR4a", 32)
	}
}
