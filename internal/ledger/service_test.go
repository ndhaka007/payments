package ledger_test

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"testing"

	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/pkg/id"
)

// noopTx executes fn directly for fast in-memory unit tests.
type noopTx struct{}

func (noopTx) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

// memLedgerRepo is a thread-safe in-memory ledger.Repository for unit testing.
type memLedgerRepo struct {
	mu       sync.Mutex
	accounts map[string]ledger.Account
	byCode   map[string]string
	balances map[string]ledger.Balance
	entries  map[string]ledger.JournalEntry
	byIdem   map[string]string
}

func newMemLedgerRepo() *memLedgerRepo {
	return &memLedgerRepo{
		accounts: make(map[string]ledger.Account),
		byCode:   make(map[string]string),
		balances: make(map[string]ledger.Balance),
		entries:  make(map[string]ledger.JournalEntry),
		byIdem:   make(map[string]string),
	}
}

func (m *memLedgerRepo) CreateAccount(_ context.Context, acc ledger.Account) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.accounts[acc.ID] = acc
	m.byCode[acc.TenantID+":"+acc.Code] = acc.ID
	m.balances[acc.ID] = ledger.Balance{
		AccountID:     acc.ID,
		AssetCode:     acc.AssetCode,
		PostedBalance: big.NewInt(0),
		PendingDebit:  big.NewInt(0),
		PendingCredit: big.NewInt(0),
	}
	return nil
}

func (m *memLedgerRepo) GetAccount(_ context.Context, accountID string) (ledger.Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.accounts[accountID]
	if !ok {
		return ledger.Account{}, ledger.ErrAccountNotFound
	}
	return a, nil
}

func (m *memLedgerRepo) GetAccountByCode(_ context.Context, tenantID, code string) (ledger.Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	aid, ok := m.byCode[tenantID+":"+code]
	if !ok {
		return ledger.Account{}, ledger.ErrAccountNotFound
	}
	return m.accounts[aid], nil
}

func (m *memLedgerRepo) GetBalance(_ context.Context, accountID string) (ledger.Balance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.balances[accountID]
	if !ok {
		return ledger.Balance{}, ledger.ErrAccountNotFound
	}
	return b, nil
}

func (m *memLedgerRepo) LockAccountsAndBalances(_ context.Context, sortedIDs []string) (map[string]ledger.Account, map[string]ledger.Balance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	accs := make(map[string]ledger.Account, len(sortedIDs))
	bals := make(map[string]ledger.Balance, len(sortedIDs))
	for _, aid := range sortedIDs {
		if a, ok := m.accounts[aid]; ok {
			accs[aid] = a
			b := m.balances[aid]
			b.PostedBalance = new(big.Int).Set(b.PostedBalance)
			bals[aid] = b
		}
	}
	return accs, bals, nil
}

func (m *memLedgerRepo) FindJournalByIdempotencyKey(_ context.Context, tenantID, key string) (*ledger.JournalEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if eid, ok := m.byIdem[tenantID+":"+key]; ok {
		e := m.entries[eid]
		return &e, nil
	}
	return nil, nil
}

func (m *memLedgerRepo) GetJournalEntry(_ context.Context, entryID string) (*ledger.JournalEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.entries[entryID]; ok {
		return &e, nil
	}
	return nil, nil
}

func (m *memLedgerRepo) InsertJournalEntry(_ context.Context, entry ledger.JournalEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[entry.ID] = entry
	if entry.IdempotencyKey != "" {
		m.byIdem[entry.TenantID+":"+entry.IdempotencyKey] = entry.ID
	}
	return nil
}

func (m *memLedgerRepo) UpdateAccountBalance(_ context.Context, accountID string, newPosted *big.Int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.balances[accountID]
	b.PostedBalance = new(big.Int).Set(newPosted)
	b.Version++
	m.balances[accountID] = b
	return nil
}

func TestDoubleEntryInvariants(t *testing.T) {
	ctx := context.Background()
	repo := newMemLedgerRepo()
	svc := ledger.NewService(repo, noopTx{})
	tenant := id.NewTenant()

	bankClearing, err := svc.CreateAccount(ctx, tenant, "rail:bank:clearing:USD", "USD", ledger.AccountTypeAsset, true)
	if err != nil {
		t.Fatalf("create bank clearing: %v", err)
	}
	userWallet, err := svc.CreateAccount(ctx, tenant, "user:u1:available:USD", "USD", ledger.AccountTypeLiability, false)
	if err != nil {
		t.Fatalf("create user wallet: %v", err)
	}

	// Verify VARCHAR(14) ID length invariant
	if len(bankClearing.ID) != id.Length || len(userWallet.ID) != id.Length {
		t.Fatalf("expected 14-char IDs, got %d and %d", len(bankClearing.ID), len(userWallet.ID))
	}

	// 1. Unbalanced entry MUST be rejected
	_, err = svc.PostJournalEntry(ctx, ledger.PostJournalRequest{
		TenantID:       tenant,
		IdempotencyKey: "unbalanced-1",
		ReferenceType:  "DEPOSIT",
		ReferenceID:    userWallet.ID,
		Postings: []ledger.PostingRequest{
			{AccountID: bankClearing.ID, AssetCode: "USD", Direction: ledger.DirectionDebit, Amount: big.NewInt(1000)},
			{AccountID: userWallet.ID, AssetCode: "USD", Direction: ledger.DirectionCredit, Amount: big.NewInt(900)},
		},
	})
	if !errors.Is(err, ledger.ErrUnbalancedEntry) {
		t.Fatalf("expected ErrUnbalancedEntry, got %v", err)
	}

	// 2. Balanced deposit: $10.00 (1000 cents)
	deposit, err := svc.PostJournalEntry(ctx, ledger.PostJournalRequest{
		TenantID:       tenant,
		IdempotencyKey: "dep-1",
		ReferenceType:  "DEPOSIT",
		ReferenceID:    userWallet.ID,
		Postings: []ledger.PostingRequest{
			{AccountID: bankClearing.ID, AssetCode: "USD", Direction: ledger.DirectionDebit, Amount: big.NewInt(1000)},
			{AccountID: userWallet.ID, AssetCode: "USD", Direction: ledger.DirectionCredit, Amount: big.NewInt(1000)},
		},
	})
	if err != nil {
		t.Fatalf("deposit failed: %v", err)
	}
	if len(deposit.ID) != id.Length {
		t.Fatalf("expected 14-char journal ID, got %q", deposit.ID)
	}

	// 3. Idempotent retry must NOT double-credit
	replay, err := svc.PostJournalEntry(ctx, ledger.PostJournalRequest{
		TenantID:       tenant,
		IdempotencyKey: "dep-1",
		ReferenceType:  "DEPOSIT",
		ReferenceID:    userWallet.ID,
		Postings: []ledger.PostingRequest{
			{AccountID: bankClearing.ID, AssetCode: "USD", Direction: ledger.DirectionDebit, Amount: big.NewInt(1000)},
			{AccountID: userWallet.ID, AssetCode: "USD", Direction: ledger.DirectionCredit, Amount: big.NewInt(1000)},
		},
	})
	if err != nil || replay.ID != deposit.ID {
		t.Fatalf("expected idempotent replay %s, got %v (err=%v)", deposit.ID, replay.ID, err)
	}

	bal, _ := svc.GetBalance(ctx, userWallet.ID)
	if bal.PostedBalance.Int64() != 1000 {
		t.Fatalf("expected user balance 1000, got %s", bal.PostedBalance.String())
	}

	// 4. Overdraft protection: trying to debit 1500 from 1000 must fail
	_, err = svc.PostJournalEntry(ctx, ledger.PostJournalRequest{
		TenantID:       tenant,
		IdempotencyKey: "overdraft-1",
		ReferenceType:  "PAYOUT",
		ReferenceID:    userWallet.ID,
		Postings: []ledger.PostingRequest{
			{AccountID: userWallet.ID, AssetCode: "USD", Direction: ledger.DirectionDebit, Amount: big.NewInt(1500)},
			{AccountID: bankClearing.ID, AssetCode: "USD", Direction: ledger.DirectionCredit, Amount: big.NewInt(1500)},
		},
	})
	if !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}

	// 5. Reversal restores balance to 0 without mutating original entry
	rev, err := svc.ReverseJournalEntry(ctx, tenant, deposit.ID, "rev-dep-1", "test reversal")
	if err != nil {
		t.Fatalf("reversal failed: %v", err)
	}
	if rev.ReversesEntryID == nil || *rev.ReversesEntryID != deposit.ID {
		t.Fatalf("expected ReversesEntryID=%s, got %v", deposit.ID, rev.ReversesEntryID)
	}
	balAfter, _ := svc.GetBalance(ctx, userWallet.ID)
	if balAfter.PostedBalance.Int64() != 0 {
		t.Fatalf("expected balance 0 after reversal, got %s", balAfter.PostedBalance.String())
	}
}
