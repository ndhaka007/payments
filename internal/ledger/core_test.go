package ledger_test

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"testing"

	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/journal"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/types"
)

type noopTx struct{}

func (noopTx) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error { return fn(ctx) }

type memAccRepo struct {
	mu   sync.Mutex
	accs map[string]account.Entity
	code map[string]string
	bals map[string]account.Balance
}

func newMemAccRepo() *memAccRepo {
	return &memAccRepo{
		accs: make(map[string]account.Entity),
		code: make(map[string]string),
		bals: make(map[string]account.Balance),
	}
}
func (m *memAccRepo) Create(_ context.Context, acc account.Entity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.accs[acc.ID] = acc
	m.code[acc.TenantID+":"+acc.Code] = acc.ID
	m.bals[acc.ID] = account.Balance{AccountID: acc.ID, AssetCode: acc.AssetCode, PostedBalance: types.NewBigInt(0)}
	return nil
}
func (m *memAccRepo) GetByID(_ context.Context, id string) (account.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.accs[id]
	if !ok {
		return account.Entity{}, account.ErrNotFound
	}
	return a, nil
}
func (m *memAccRepo) GetByCode(_ context.Context, tenantID, code string) (account.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	aid, ok := m.code[tenantID+":"+code]
	if !ok {
		return account.Entity{}, account.ErrNotFound
	}
	return m.accs[aid], nil
}
func (m *memAccRepo) GetBalance(_ context.Context, id string) (account.Balance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.bals[id]
	if !ok {
		return account.Balance{}, account.ErrNotFound
	}
	return b, nil
}
func (m *memAccRepo) GetTotalBalanceByPrefix(_ context.Context, tenantID, prefix string) (*big.Int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sum := big.NewInt(0)
	for _, a := range m.accs {
		if a.TenantID == tenantID && len(a.Code) >= len(prefix) && a.Code[:len(prefix)] == prefix {
			sum.Add(sum, m.bals[a.ID].PostedBalance.Int)
		}
	}
	return sum, nil
}
func (m *memAccRepo) ListByPrefix(_ context.Context, tenantID, prefix string) ([]account.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []account.Entity
	for _, a := range m.accs {
		if a.TenantID == tenantID && len(a.Code) >= len(prefix) && a.Code[:len(prefix)] == prefix {
			out = append(out, a)
		}
	}
	return out, nil
}
func (m *memAccRepo) LockForUpdate(_ context.Context, ids []string) (map[string]account.Entity, map[string]account.Balance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	accs := make(map[string]account.Entity, len(ids))
	bals := make(map[string]account.Balance, len(ids))
	for _, aid := range ids {
		if a, ok := m.accs[aid]; ok {
			accs[aid] = a
			b := m.bals[aid]
			b.PostedBalance = types.FromBigInt(b.PostedBalance.Int)
			bals[aid] = b
		}
	}
	return accs, bals, nil
}
func (m *memAccRepo) UpdateBalance(_ context.Context, id string, newPosted *big.Int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.bals[id]
	b.PostedBalance = types.FromBigInt(newPosted)
	b.Version++
	m.bals[id] = b
	return nil
}

type memJournalRepo struct {
	mu      sync.Mutex
	entries map[string]journal.Entity
	byIdem  map[string]string
}

func newMemJournalRepo() *memJournalRepo {
	return &memJournalRepo{entries: make(map[string]journal.Entity), byIdem: make(map[string]string)}
}
func (m *memJournalRepo) Create(_ context.Context, e journal.Entity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[e.ID] = e
	if e.IdempotencyKey != "" {
		m.byIdem[e.TenantID+":"+e.IdempotencyKey] = e.ID
	}
	return nil
}
func (m *memJournalRepo) GetByID(_ context.Context, id string) (*journal.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.entries[id]; ok {
		return &e, nil
	}
	return nil, nil
}
func (m *memJournalRepo) FindByIdempotencyKey(_ context.Context, tenantID, key string) (*journal.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if eid, ok := m.byIdem[tenantID+":"+key]; ok {
		e := m.entries[eid]
		return &e, nil
	}
	return nil, nil
}
func (m *memJournalRepo) FindByPaymentAndType(_ context.Context, paymentID, refType string) (*journal.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.entries {
		if e.PaymentID != nil && *e.PaymentID == paymentID && e.ReferenceType == refType {
			cp := e
			return &cp, nil
		}
	}
	return nil, nil
}

type memPostingRepo struct {
	mu    sync.Mutex
	lines map[string][]posting.Entity
}

func newMemPostingRepo() *memPostingRepo {
	return &memPostingRepo{lines: make(map[string][]posting.Entity)}
}
func (m *memPostingRepo) CreateBatch(_ context.Context, lines []posting.Entity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, l := range lines {
		m.lines[l.JournalEntryID] = append(m.lines[l.JournalEntryID], l)
	}
	return nil
}
func (m *memPostingRepo) ListByJournalID(_ context.Context, jid string) ([]posting.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]posting.Entity(nil), m.lines[jid]...), nil
}

func TestDoubleEntryInvariantsAcrossSRPRepos(t *testing.T) {
	ctx := context.Background()
	core := ledger.NewCore(newMemAccRepo(), newMemJournalRepo(), newMemPostingRepo(), noopTx{})
	tenant := id.NewTenant()

	clearing, err := core.Accounts.Create(ctx, account.CreateInput{
		TenantID: tenant, Code: "rail:bank:clearing:USD", AssetCode: "USD", AccountType: account.TypeAsset, AllowOverdraft: true,
	})
	if err != nil {
		t.Fatalf("create clearing: %v", err)
	}
	userAcc, err := core.Accounts.Create(ctx, account.CreateInput{
		TenantID: tenant, Code: "user:u1:available:USD", AssetCode: "USD", AccountType: account.TypeLiability, AllowOverdraft: false,
	})
	if err != nil {
		t.Fatalf("create userAcc: %v", err)
	}

	if len(clearing.ID) != id.Length || len(userAcc.ID) != id.Length {
		t.Fatalf("expected 14-char IDs, got %d and %d", len(clearing.ID), len(userAcc.ID))
	}

	// 1. Unbalanced entry rejected
	_, err = core.Post(ctx, ledger.PostRequest{
		TenantID: tenant, IdempotencyKey: "unbal-1", ReferenceType: "DEPOSIT", ReferenceID: userAcc.ID,
		Postings: []posting.Request{
			{AccountID: clearing.ID, AssetCode: "USD", Direction: account.DirectionDebit, Amount: big.NewInt(1000)},
			{AccountID: userAcc.ID, AssetCode: "USD", Direction: account.DirectionCredit, Amount: big.NewInt(900)},
		},
	})
	if !errors.Is(err, posting.ErrUnbalancedEntry) {
		t.Fatalf("expected ErrUnbalancedEntry, got %v", err)
	}

	// 2. Balanced deposit + idempotent replay
	dep, err := core.Post(ctx, ledger.PostRequest{
		TenantID: tenant, IdempotencyKey: "dep-1", ReferenceType: "DEPOSIT", ReferenceID: userAcc.ID,
		Postings: []posting.Request{
			{AccountID: clearing.ID, AssetCode: "USD", Direction: account.DirectionDebit, Amount: big.NewInt(1000)},
			{AccountID: userAcc.ID, AssetCode: "USD", Direction: account.DirectionCredit, Amount: big.NewInt(1000)},
		},
	})
	if err != nil {
		t.Fatalf("deposit failed: %v", err)
	}
	replay, err := core.Post(ctx, ledger.PostRequest{
		TenantID: tenant, IdempotencyKey: "dep-1", ReferenceType: "DEPOSIT", ReferenceID: userAcc.ID,
		Postings: []posting.Request{
			{AccountID: clearing.ID, AssetCode: "USD", Direction: account.DirectionDebit, Amount: big.NewInt(1000)},
			{AccountID: userAcc.ID, AssetCode: "USD", Direction: account.DirectionCredit, Amount: big.NewInt(1000)},
		},
	})
	if err != nil || replay.Entry.ID != dep.Entry.ID {
		t.Fatalf("expected idempotent replay %s, got %v (err=%v)", dep.Entry.ID, replay.Entry.ID, err)
	}

	// 3. Overdraft rejected
	_, err = core.Post(ctx, ledger.PostRequest{
		TenantID: tenant, IdempotencyKey: "od-1", ReferenceType: "PAYOUT", ReferenceID: userAcc.ID,
		Postings: []posting.Request{
			{AccountID: userAcc.ID, AssetCode: "USD", Direction: account.DirectionDebit, Amount: big.NewInt(1500)},
			{AccountID: clearing.ID, AssetCode: "USD", Direction: account.DirectionCredit, Amount: big.NewInt(1500)},
		},
	})
	if !errors.Is(err, account.ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}

	// 4. Reversal restores balance to 0
	rev, err := core.Reverse(ctx, tenant, dep.Entry.ID, "rev-1", "test reversal")
	if err != nil || rev.Entry.ReversesEntryID == nil || *rev.Entry.ReversesEntryID != dep.Entry.ID {
		t.Fatalf("reversal failed: %v", err)
	}
	bal, _ := core.Accounts.GetBalance(ctx, userAcc.ID)
	if bal.PostedBalance.Int64() != 0 {
		t.Fatalf("expected 0 balance after reversal, got %s", bal.PostedBalance.String())
	}
}
