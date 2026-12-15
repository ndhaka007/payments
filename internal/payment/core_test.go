package payment_test

import (
	"context"
	"math/big"
	"sync"
	"testing"

	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/journal"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/internal/payment"
	"github.com/ndhaka007/payments/internal/payment/legs"
	"github.com/ndhaka007/payments/internal/payment/payments"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/types"
)

type noopTx struct{}

func (noopTx) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error { return fn(ctx) }

type memOutbox struct {
	mu     sync.Mutex
	events []string
}

func (m *memOutbox) Enqueue(_ context.Context, _, _, eventType string, _ any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, eventType)
	return nil
}

type memHistoryRepo struct {
	mu    sync.Mutex
	count int
}

func (m *memHistoryRepo) Record(_ context.Context, _ string, _ *string, _, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.count++
	return nil
}

type memPaymentsRepo struct {
	mu   sync.Mutex
	data map[string]payments.Entity
}

func newMemPaymentsRepo() *memPaymentsRepo { return &memPaymentsRepo{data: make(map[string]payments.Entity)} }
func (m *memPaymentsRepo) Create(_ context.Context, p payments.Entity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[p.ID] = p
	return nil
}
func (m *memPaymentsRepo) GetByID(_ context.Context, id string) (payments.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.data[id]
	if !ok {
		return payments.Entity{}, payments.ErrNotFound
	}
	return p, nil
}
func (m *memPaymentsRepo) UpdateStatus(_ context.Context, id string, to payments.Status, _ int64, railID, reason string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.data[id]
	p.Status = to
	if railID != "" {
		p.DestRailID = railID
	}
	if reason != "" {
		p.FailureReason = reason
	}
	p.Version++
	m.data[id] = p
	return p.Version, nil
}

type memLegsRepo struct {
	mu   sync.Mutex
	data map[string][]legs.Entity
}

func newMemLegsRepo() *memLegsRepo { return &memLegsRepo{data: make(map[string][]legs.Entity)} }
func (m *memLegsRepo) Create(_ context.Context, l legs.Entity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[l.PaymentID] = append(m.data[l.PaymentID], l)
	return nil
}
func (m *memLegsRepo) UpdateStatus(_ context.Context, legID, status, railTxID, failureCode string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for pid, list := range m.data {
		for i := range list {
			if list[i].ID == legID {
				list[i].Status = status
				if railTxID != "" {
					list[i].RailTxID = railTxID
				}
				list[i].FailureCode = failureCode
				m.data[pid] = list
				return nil
			}
		}
	}
	return nil
}
func (m *memLegsRepo) ListByPaymentID(_ context.Context, pid string) ([]legs.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]legs.Entity(nil), m.data[pid]...), nil
}
func (m *memLegsRepo) FindByExternalRef(_ context.Context, externalRef string) (legs.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, list := range m.data {
		for _, l := range list {
			if l.ExternalRef == externalRef {
				return l, nil
			}
		}
	}
	return legs.Entity{}, payments.ErrNotFound
}
func (m *memLegsRepo) ListByStatus(_ context.Context, status string, _ int) ([]legs.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []legs.Entity
	for _, list := range m.data {
		for _, l := range list {
			if l.Status == status {
				out = append(out, l)
			}
		}
	}
	return out, nil
}

type memAccRepo struct {
	mu   sync.Mutex
	accs map[string]account.Entity
	code map[string]string
	bals map[string]account.Balance
}

func newMemAccRepo() *memAccRepo {
	return &memAccRepo{accs: make(map[string]account.Entity), code: make(map[string]string), bals: make(map[string]account.Balance)}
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
	return m.bals[id], nil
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
	accs := make(map[string]account.Entity)
	bals := make(map[string]account.Balance)
	for _, aid := range ids {
		accs[aid] = m.accs[aid]
		b := m.bals[aid]
		b.PostedBalance = types.FromBigInt(b.PostedBalance.Int)
		bals[aid] = b
	}
	return accs, bals, nil
}
func (m *memAccRepo) UpdateBalance(_ context.Context, id string, newPosted *big.Int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.bals[id]
	b.PostedBalance = types.FromBigInt(newPosted)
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
	m.byIdem[e.TenantID+":"+e.IdempotencyKey] = e.ID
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

func newMemPostingRepo() *memPostingRepo { return &memPostingRepo{lines: make(map[string][]posting.Entity)} }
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

func TestPaymentFailoverCompensationAndCrossBorder(t *testing.T) {
	ctx := context.Background()
	tenant := id.NewTenant()

	lCore := ledger.NewCore(newMemAccRepo(), newMemJournalRepo(), newMemPostingRepo(), noopTx{})
	reg := rail.NewRegistry()
	reg.RegisterFactory(rail.RailTypeBankAPI, rail.NewMockBankAdapter)
	reg.RegisterFactory(rail.RailTypeStablecoin, rail.NewMockStablecoinAdapter)

	pBankRaw, _ := reg.BuildAndRegister(rail.AdapterConfig{RailID: "bank_primary", RailType: rail.RailTypeBankAPI, Assets: []string{"USD"}, Priority: 10})
	bBankRaw, _ := reg.BuildAndRegister(rail.AdapterConfig{RailID: "bank_backup", RailType: rail.RailTypeBankAPI, Assets: []string{"USD"}, Priority: 5})
	_, _ = reg.BuildAndRegister(rail.AdapterConfig{RailID: "stable_usdc_base", RailType: rail.RailTypeStablecoin, Assets: []string{"USDC_BASE"}, Priority: 10})

	primaryBank := pBankRaw.(*rail.MockBankAdapter)
	backupBank := bBankRaw.(*rail.MockBankAdapter)

	pCore := payment.NewCore(
		payments.NewCore(newMemPaymentsRepo()),
		legs.NewCore(newMemLegsRepo()),
		&memHistoryRepo{},
		nil,
		lCore,
		rail.NewSmartRouter(reg),
		&memOutbox{},
		noopTx{},
	)

	// Seed $500.00 (50000 cents)
	funding, _ := lCore.Accounts.Create(ctx, account.CreateInput{TenantID: tenant, Code: "rail:funding:USD", AssetCode: "USD", AccountType: account.TypeAsset, AllowOverdraft: true})
	userAcc, _ := lCore.Accounts.Create(ctx, account.CreateInput{TenantID: tenant, Code: "user:u1:available:USD", AssetCode: "USD", AccountType: account.TypeLiability})
	_, err := lCore.Post(ctx, ledger.PostRequest{
		TenantID: tenant, IdempotencyKey: "seed-1", ReferenceType: "DEPOSIT", ReferenceID: userAcc.ID,
		Postings: []posting.Request{
			{AccountID: funding.ID, AssetCode: "USD", Direction: account.DirectionDebit, Amount: big.NewInt(50000)},
			{AccountID: userAcc.ID, AssetCode: "USD", Direction: account.DirectionCredit, Amount: big.NewInt(50000)},
		},
	})
	if err != nil {
		t.Fatalf("seed failed: %v", err)
	}

	// 1. Primary bank DOWN -> automatic safe failover to backup bank
	primaryBank.SetDown(true)
	res, err := pCore.Execute(ctx, payments.CreateInput{
		TenantID: tenant, IdempotencyKey: "pay-1", SourceAccountID: userAcc.ID,
		SourceAsset: "USD", SourceAmount: "10000", DestAsset: "USD",
		Destination: rail.Destination{Type: "ACH", AccountNumber: "123456789"},
	})
	if err != nil || res.Payment.Status != payments.StatusCompleted || res.Payment.DestRailID != "bank_backup" {
		t.Fatalf("expected failover COMPLETED on bank_backup, got %+v (err=%v)", res, err)
	}
	if len(res.Legs) != 2 || res.Legs[0].Status != "FAILED" || res.Legs[1].Status != "SETTLED" {
		t.Fatalf("expected 2 legs (FAILED -> SETTLED), got %+v", res.Legs)
	}

	// 2. Both banks DOWN -> compensation saga releases funds back to user
	backupBank.SetDown(true)
	resFail, err := pCore.Execute(ctx, payments.CreateInput{
		TenantID: tenant, IdempotencyKey: "pay-2", SourceAccountID: userAcc.ID,
		SourceAsset: "USD", SourceAmount: "15000", DestAsset: "USD",
		Destination: rail.Destination{Type: "ACH", AccountNumber: "123456789"},
	})
	if err != nil || resFail.Payment.Status != payments.StatusFailed {
		t.Fatalf("expected FAILED after all rails down, got %+v (err=%v)", resFail, err)
	}
	bal, _ := lCore.Accounts.GetBalance(ctx, userAcc.ID)
	if bal.PostedBalance.Int64() != 40000 {
		t.Fatalf("expected balance 40000 restored after compensation, got %s", bal.PostedBalance.String())
	}

	// 3. Cross-border USD -> USDC_BASE
	resCross, err := pCore.Execute(ctx, payments.CreateInput{
		TenantID: tenant, IdempotencyKey: "pay-3", SourceAccountID: userAcc.ID,
		SourceAsset: "USD", SourceAmount: "5000", DestAsset: "USDC_BASE", DestAmount: "50000000",
		Destination: rail.Destination{Type: "WALLET_EVM", WalletAddress: "0x71C7656EC7ab88b098defB751B7401B5f6d8976F"},
	})
	if err != nil || resCross.Payment.Status != payments.StatusCompleted || resCross.Payment.DestRailID != "stable_usdc_base" {
		t.Fatalf("expected cross-border COMPLETED on stable_usdc_base, got %+v (err=%v)", resCross, err)
	}
	balFinal, _ := lCore.Accounts.GetBalance(ctx, userAcc.ID)
	if balFinal.PostedBalance.Int64() != 35000 {
		t.Fatalf("expected final balance 35000, got %s", balFinal.PostedBalance.String())
	}

	// 4. Refund completed USD payment -> reverses settlement + reserve, restores $100.00!
	refRes, err := pCore.Refund(ctx, tenant, res.Payment.ID, "ref-1", "customer requested refund")
	if err != nil || refRes.Payment.Status != payments.StatusReversed {
		t.Fatalf("expected REVERSED after refund, got %+v (err=%v)", refRes, err)
	}
	balAfterRefund, _ := lCore.Accounts.GetBalance(ctx, userAcc.ID)
	if balAfterRefund.PostedBalance.Int64() != 45000 {
		t.Fatalf("expected balance 45000 after $100 refund, got %s", balAfterRefund.PostedBalance.String())
	}

	// 5. Inbound Pay-In (Hosted Bank Page) -> Webhook PAYIN_CONFIRMED credits user!
	backupBank.SetDown(false)
	payin, err := pCore.CreatePayin(ctx, payment.PayinInput{
		TenantID: tenant, IdempotencyKey: "payin-1", DestinationAccountID: userAcc.ID,
		Asset: "USD", Amount: "20000",
	})
	if err != nil || payin.Status != payments.StatusAwaitingCustomerAction || payin.Instructions.RedirectURL == "" {
		t.Fatalf("expected AWAITING_CUSTOMER_ACTION with RedirectURL, got %+v (err=%v)", payin, err)
	}
	if err := pCore.HandleRailEvent(ctx, rail.Event{
		RailID: payin.RailID, ExternalRef: payin.Instructions.ReferenceCode, RailTxID: "bnk_in_999", Type: "PAYIN_CONFIRMED",
	}); err != nil {
		t.Fatalf("PAYIN_CONFIRMED webhook failed: %v", err)
	}
	balAfterPayin, _ := lCore.Accounts.GetBalance(ctx, userAcc.ID)
	if balAfterPayin.PostedBalance.Int64() != 65000 {
		t.Fatalf("expected balance 65000 after $200 payin, got %s", balAfterPayin.PostedBalance.String())
	}
}
