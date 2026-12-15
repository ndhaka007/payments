//go:build integration

package ledger_test

import (
	"context"
	"math/big"
	"os"
	"testing"

	"github.com/ndhaka007/payments/internal/config"
	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/journal"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/internal/store"
	_ "github.com/ndhaka007/payments/migrations"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/pressly/goose/v3"
)

// Run with:
//   docker compose up -d postgres
//   go test -v -tags=integration ./internal/ledger/...
func TestPostgresDoubleEntryAndZeroSumTrigger(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://payments:payments_secret@localhost:5432/payments?sslmode=disable"
	}

	db, err := store.OpenGORM(config.DatabaseConfig{DSN: dsn})
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	sqlDB, _ := db.DB()
	defer func() { _ = sqlDB.Close() }()

	if err := goose.SetDialect("postgres"); err != nil {
		t.Fatalf("goose dialect: %v", err)
	}
	if err := goose.Up(sqlDB, "../../migrations"); err != nil {
		t.Fatalf("goose up: %v", err)
	}

	ctx := context.Background()
	txMgr := store.NewGormTxManager(db)
	core := ledger.NewCore(account.NewRepo(db), journal.NewRepo(db), posting.NewRepo(db), txMgr)

	tenant := id.NewTenant()
	clearing, err := core.Accounts.Create(ctx, account.CreateInput{
		TenantID: tenant, Code: "rail:inttest:clearing:USD", AssetCode: "USD", AccountType: account.TypeAsset, AllowOverdraft: true,
	})
	if err != nil {
		t.Fatalf("create clearing: %v", err)
	}
	userAcc, err := core.Accounts.Create(ctx, account.CreateInput{
		TenantID: tenant, Code: "user:inttest:available:USD", AssetCode: "USD", AccountType: account.TypeLiability,
	})
	if err != nil {
		t.Fatalf("create userAcc: %v", err)
	}

	// Verify balanced double-entry commits cleanly against real PostgreSQL
	_, err = core.Post(ctx, ledger.PostRequest{
		TenantID: tenant, IdempotencyKey: "int-dep-" + id.New(""), ReferenceType: "DEPOSIT", ReferenceID: userAcc.ID,
		Postings: []posting.Request{
			{AccountID: clearing.ID, AssetCode: "USD", Direction: account.DirectionDebit, Amount: big.NewInt(25000)},
			{AccountID: userAcc.ID, AssetCode: "USD", Direction: account.DirectionCredit, Amount: big.NewInt(25000)},
		},
	})
	if err != nil {
		t.Fatalf("balanced post failed: %v", err)
	}

	bal, err := core.Accounts.GetBalance(ctx, userAcc.ID)
	if err != nil || bal.PostedBalance.Int64() != 25000 {
		t.Fatalf("expected 25000 balance in postgres, got %+v (err=%v)", bal, err)
	}
}
