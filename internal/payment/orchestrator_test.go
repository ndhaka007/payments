package payment_test

import (
	"context"
	"math/big"
	"sync"
	"testing"

	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/payment"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/pkg/id"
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
	m.balances[acc.ID] = ledger.Balance{AccountID: acc.ID, AssetCode: acc.AssetCode, PostedBalance: big.NewInt(0)}
	return nil
}
func (m *memLedgerRepo) GetAccount(_ context.Context, id string) (ledger.Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.accounts[id]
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
func (m *memLedgerRepo) GetBalance(_ context.Context, id string) (ledger.Balance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.balances[id], nil
}
func (m *memLedgerRepo) LockAccountsAndBalances(_ context.Context, ids []string) (map[string]ledger.Account, map[string]ledger.Balance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	accs := make(map[string]ledger.Account)
	bals := make(map[string]ledger.Balance)
	for _, aid := range ids {
		accs[aid] = m.accounts[aid]
		b := m.balances[aid]
		b.PostedBalance = new(big.Int).Set(b.PostedBalance)
		bals[aid] = b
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
func (m *memLedgerRepo) GetJournalEntry(_ context.Context, id string) (*ledger.JournalEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return nil, nil
	}
	return &e, nil
}
func (m *memLedgerRepo) InsertJournalEntry(_ context.Context, entry ledger.JournalEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[entry.ID] = entry
	m.byIdem[entry.TenantID+":"+entry.IdempotencyKey] = entry.ID
	return nil
}
func (m *memLedgerRepo) UpdateAccountBalance(_ context.Context, id string, newPosted *big.Int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.balances[id]
	b.PostedBalance = new(big.Int).Set(newPosted)
	m.balances[id] = b
	return nil
}

type memPayRepo struct {
	mu       sync.Mutex
	payments map[string]payment.Payment
	legs     map[string][]payment.Leg
}

func newMemPayRepo() *memPayRepo {
	return &memPayRepo{
		payments: make(map[string]payment.Payment),
		legs:     make(map[string][]payment.Leg),
	}
}

func (m *memPayRepo) CreatePayment(_ context.Context, p payment.Payment) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.payments[p.ID] = p
	return nil
}
func (m *memPayRepo) GetPayment(_ context.Context, paymentID string) (payment.Payment, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.payments[paymentID]
	if !ok {
		return payment.Payment{}, payment.ErrPaymentNotFound
	}
	p.Legs = append([]payment.Leg(nil), m.legs[paymentID]...)
	return p, nil
}
func (m *memPayRepo) UpdatePaymentStatus(_ context.Context, paymentID string, from, to payment.Status, expectedVersion int64, railID, reason string) (int64, error) {
	if err := payment.ValidateTransition(from, to); err != nil {
		return expectedVersion, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.payments[paymentID]
	p.Status = to
	if railID != "" {
		p.DestRailID = railID
	}
	if reason != "" {
		p.FailureReason = reason
	}
	p.Version++
	m.payments[paymentID] = p
	return p.Version, nil
}
func (m *memPayRepo) CreateLeg(_ context.Context, leg payment.Leg) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.legs[leg.PaymentID] = append(m.legs[leg.PaymentID], leg)
	return nil
}
func (m *memPayRepo) UpdateLeg(_ context.Context, legID, status, railTxID, failureCode string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for pid, list := range m.legs {
		for i := range list {
			if list[i].ID == legID {
				list[i].Status = status
				if railTxID != "" {
					list[i].RailTxID = railTxID
				}
				list[i].FailureCode = failureCode
				m.legs[pid] = list
				return nil
			}
		}
	}
	return nil
}
func (m *memPayRepo) ListLegs(_ context.Context, paymentID string) ([]payment.Leg, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]payment.Leg(nil), m.legs[paymentID]...), nil
}
func (m *memPayRepo) RecordInboxEvent(_ context.Context, _, _ string) (bool, error) { return true, nil }

func setupTestOrchestrator(t *testing.T) (*payment.Orchestrator, *ledger.Service, *rail.MockBankAdapter, *rail.MockBankAdapter, string, string) {
	t.Helper()
	ctx := context.Background()
	tenant := id.NewTenant()

	lRepo := newMemLedgerRepo()
	lSvc := ledger.NewService(lRepo, noopTx{})
	pRepo := newMemPayRepo()
	ob := &memOutbox{}

	reg := rail.NewRegistry()
	reg.RegisterFactory(rail.RailTypeBankAPI, rail.NewMockBankAdapter)
	reg.RegisterFactory(rail.RailTypeStablecoin, rail.NewMockStablecoinAdapter)

	pBankRaw, _ := reg.BuildAndRegister(rail.AdapterConfig{RailID: "bank_primary", RailType: rail.RailTypeBankAPI, Assets: []string{"USD"}, Priority: 10})
	bBankRaw, _ := reg.BuildAndRegister(rail.AdapterConfig{RailID: "bank_backup", RailType: rail.RailTypeBankAPI, Assets: []string{"USD"}, Priority: 5})
	_, _ = reg.BuildAndRegister(rail.AdapterConfig{RailID: "stable_usdc_base", RailType: rail.RailTypeStablecoin, Assets: []string{"USDC_BASE"}, Priority: 10})

	router := rail.NewSmartRouter(reg)
	orch := payment.NewOrchestrator(pRepo, lSvc, router, ob, noopTx{})

	// Fund user account with $500.00 (50000 cents)
	funding, _ := lSvc.CreateAccount(ctx, tenant, "rail:funding:clearing:USD", "USD", ledger.AccountTypeAsset, true)
	userAcc, _ := lSvc.CreateAccount(ctx, tenant, "user:u1:available:USD", "USD", ledger.AccountTypeLiability, false)
	_, err := lSvc.PostJournalEntry(ctx, ledger.PostJournalRequest{
		TenantID:       tenant,
		IdempotencyKey: "seed-fund",
		ReferenceType:  "DEPOSIT",
		ReferenceID:    userAcc.ID,
		Postings: []ledger.PostingRequest{
			{AccountID: funding.ID, AssetCode: "USD", Direction: ledger.DirectionDebit, Amount: big.NewInt(50000)},
			{AccountID: userAcc.ID, AssetCode: "USD", Direction: ledger.DirectionCredit, Amount: big.NewInt(50000)},
		},
	})
	if err != nil {
		t.Fatalf("seed deposit failed: %v", err)
	}

	return orch, lSvc, pBankRaw.(*rail.MockBankAdapter), bBankRaw.(*rail.MockBankAdapter), tenant, userAcc.ID
}

func TestPaymentFailoverAndCompensationSaga(t *testing.T) {
	ctx := context.Background()
	orch, lSvc, primaryBank, backupBank, tenant, userAccID := setupTestOrchestrator(t)

	// 1. Primary bank is DOWN -> Safe Failover to backup bank succeeds without double-debiting!
	primaryBank.SetDown(true)
	p, err := orch.ExecutePayment(ctx, payment.CreatePaymentRequest{
		TenantID:        tenant,
		IdempotencyKey:  "pay-failover-1",
		SourceAccountID: userAccID,
		SourceAsset:     "USD",
		SourceAmount:    big.NewInt(10000), // $100.00
		DestAsset:       "USD",
		Destination:     rail.Destination{Type: "ACH", AccountNumber: "123456789"},
	})
	if err != nil {
		t.Fatalf("failover payment failed: %v", err)
	}
	if p.Status != payment.StatusCompleted {
		t.Fatalf("expected COMPLETED, got %s", p.Status)
	}
	if p.DestRailID != "bank_backup" {
		t.Fatalf("expected failover to bank_backup, got %s", p.DestRailID)
	}
	if len(p.Legs) != 2 || p.Legs[0].Status != "FAILED" || p.Legs[1].Status != "SETTLED" {
		t.Fatalf("expected 2 legs (FAILED -> SETTLED), got %+v", p.Legs)
	}

	bal, _ := lSvc.GetBalance(ctx, userAccID)
	if bal.PostedBalance.Int64() != 40000 {
		t.Fatalf("expected balance 40000 ($400.00), got %s", bal.PostedBalance.String())
	}

	// 2. BOTH banks DOWN -> Compensation Saga releases funds back to user!
	backupBank.SetDown(true)
	pFail, err := orch.ExecutePayment(ctx, payment.CreatePaymentRequest{
		TenantID:        tenant,
		IdempotencyKey:  "pay-all-down-1",
		SourceAccountID: userAccID,
		SourceAsset:     "USD",
		SourceAmount:    big.NewInt(15000),
		DestAsset:       "USD",
		Destination:     rail.Destination{Type: "ACH", AccountNumber: "123456789"},
	})
	if err != nil {
		t.Fatalf("compensation run errored: %v", err)
	}
	if pFail.Status != payment.StatusFailed {
		t.Fatalf("expected FAILED after all rails down, got %s", pFail.Status)
	}
	balAfterComp, _ := lSvc.GetBalance(ctx, userAccID)
	if balAfterComp.PostedBalance.Int64() != 40000 {
		t.Fatalf("expected balance 40000 restored after compensation, got %s", balAfterComp.PostedBalance.String())
	}

	// 3. Cross-border Fiat USD -> Stablecoin USDC_BASE payment!
	pCross, err := orch.ExecutePayment(ctx, payment.CreatePaymentRequest{
		TenantID:        tenant,
		IdempotencyKey:  "pay-crossborder-1",
		SourceAccountID: userAccID,
		SourceAsset:     "USD",
		SourceAmount:    big.NewInt(5000),      // $50.00
		DestAsset:       "USDC_BASE",           // 6 decimals
		DestAmount:      big.NewInt(50_000000), // 50.000000 USDC
		Destination:     rail.Destination{Type: "WALLET_EVM", WalletAddress: "0x71C7656EC7ab88b098defB751B7401B5f6d8976F"},
	})
	if err != nil {
		t.Fatalf("cross-border payment failed: %v", err)
	}
	if pCross.Status != payment.StatusCompleted || pCross.DestRailID != "stable_usdc_base" {
		t.Fatalf("expected COMPLETED on stable_usdc_base, got %s on %s", pCross.Status, pCross.DestRailID)
	}
	balFinal, _ := lSvc.GetBalance(ctx, userAccID)
	if balFinal.PostedBalance.Int64() != 35000 {
		t.Fatalf("expected final balance 35000 ($350.00), got %s", balFinal.PostedBalance.String())
	}
}

func TestStateMachineRejectsIllegalTransitions(t *testing.T) {
	if err := payment.ValidateTransition(payment.StatusCreated, payment.StatusCompleted); err == nil {
		t.Fatal("expected CREATED -> COMPLETED to be rejected")
	}
	if err := payment.ValidateTransition(payment.StatusCreated, payment.StatusFundsReserved); err != nil {
		t.Fatalf("expected CREATED -> FUNDS_RESERVED to be allowed, got %v", err)
	}
}
