package quote_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ndhaka007/payments/internal/quote"
	"github.com/ndhaka007/payments/pkg/id"
)

type memQuoteRepo struct {
	mu   sync.Mutex
	data map[string]quote.Entity
}

func newMemQuoteRepo() *memQuoteRepo { return &memQuoteRepo{data: make(map[string]quote.Entity)} }
func (m *memQuoteRepo) Create(_ context.Context, q quote.Entity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[q.ID] = q
	return nil
}
func (m *memQuoteRepo) GetByID(_ context.Context, qid string) (quote.Entity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.data[qid]
	if !ok {
		return quote.Entity{}, quote.ErrNotFound
	}
	return q, nil
}
func (m *memQuoteRepo) MarkConsumed(_ context.Context, qid string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	q := m.data[qid]
	if q.Status != "ACTIVE" {
		return quote.ErrAlreadyConsumed
	}
	q.Status = "CONSUMED"
	m.data[qid] = q
	return nil
}

func TestQuoteFXMathAndSingleUseConsume(t *testing.T) {
	ctx := context.Background()
	core := quote.NewCore(newMemQuoteRepo(), quote.StaticRateProvider{}, 60*time.Second, 50) // 0.50% fee
	tenant := id.NewTenant()

	// $1000.00 USD (100000 cents) -> USDC_BASE (6 decimals)
	// Fee: 0.50% = 500 cents ($5.00), Net: $995.00 -> 995_000000 USDC_BASE
	q, err := core.Create(ctx, quote.CreateInput{
		TenantID:     tenant,
		SourceAsset:  "USD",
		SourceAmount: "100000",
		DestAsset:    "USDC_BASE",
	})
	if err != nil {
		t.Fatalf("create quote failed: %v", err)
	}
	if len(q.ID) != id.Length {
		t.Fatalf("expected 14-char quote ID, got %q", q.ID)
	}
	if q.FeeAmount.Int64() != 500 {
		t.Fatalf("expected fee 500 cents, got %s", q.FeeAmount.String())
	}
	if q.DestAmount.Int64() != 995_000000 {
		t.Fatalf("expected 995000000 USDC_BASE minor units, got %s", q.DestAmount.String())
	}

	// Single-use consume succeeds once and rejects second use
	consumed, err := core.Consume(ctx, q.ID)
	if err != nil || consumed.Status != "CONSUMED" {
		t.Fatalf("expected CONSUMED, got %+v (err=%v)", consumed, err)
	}
	if _, err := core.Consume(ctx, q.ID); !errors.Is(err, quote.ErrAlreadyConsumed) {
		t.Fatalf("expected ErrAlreadyConsumed on second use, got %v", err)
	}
}
