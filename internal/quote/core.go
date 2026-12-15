package quote

import (
	"context"
	"fmt"
	"time"

	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/ndhaka007/payments/pkg/types"
	"github.com/shopspring/decimal"
	"go.uber.org/zap"
)

// RateProvider abstracts FX rate lookup (Strategy pattern — swap for live LP/Chainlink/ECB feed).
type RateProvider interface {
	GetRate(ctx context.Context, sourceAsset, destAsset string) (rate decimal.Decimal, srcDecimals int32, dstDecimals int32, err error)
}

// StaticRateProvider provides deterministic sandbox FX rates for local/dev corridors.
type StaticRateProvider struct{}

var (
	assetDecimals = map[string]int32{
		"USD": 2, "EUR": 2, "INR": 2, "USDC_BASE": 6, "USDC_SOL": 6,
	}
	staticRates = map[string]string{
		"USD:USDC_BASE": "1.0000",
		"USD:USDC_SOL":  "1.0000",
		"USDC_BASE:USD": "1.0000",
		"USDC_SOL:USD":  "1.0000",
		"USD:EUR":       "0.9200",
		"EUR:USD":       "1.0870",
		"USD:INR":       "84.5000",
		"USDC_BASE:EUR": "0.9200",
		"USDC_BASE:INR": "84.5000",
	}
)

func (StaticRateProvider) GetRate(_ context.Context, src, dst string) (decimal.Decimal, int32, int32, error) {
	srcDec, okS := assetDecimals[src]
	dstDec, okD := assetDecimals[dst]
	if !okS || !okD {
		return decimal.Zero, 0, 0, fmt.Errorf("%w: %s -> %s", ErrUnsupportedPair, src, dst)
	}
	if src == dst {
		return decimal.NewFromInt(1), srcDec, dstDec, nil
	}
	raw, ok := staticRates[src+":"+dst]
	if !ok {
		return decimal.Zero, 0, 0, fmt.Errorf("%w: %s -> %s", ErrUnsupportedPair, src, dst)
	}
	r, err := decimal.NewFromString(raw)
	return r, srcDec, dstDec, err
}

// Core locks TTL-bound FX quotes using exact shopspring/decimal arithmetic (0.50% platform fee).
type Core struct {
	repo   Repository
	rates  RateProvider
	ttl    time.Duration
	feeBps int64 // e.g. 50 = 0.50%
	log    *zap.Logger
}

func NewCore(repo Repository, rates RateProvider, ttl time.Duration, feeBps int64) *Core {
	if rates == nil {
		rates = StaticRateProvider{}
	}
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	return &Core{
		repo:   repo,
		rates:  rates,
		ttl:    ttl,
		feeBps: feeBps,
		log:    logger.Default().With(zap.String("component", "quote_core")),
	}
}

// Create computes exact minor-unit conversion & fee using decimal math and persists the locked quote.
func (c *Core) Create(ctx context.Context, in CreateInput) (Entity, error) {
	if err := in.Validate(); err != nil {
		return Entity{}, err
	}

	rate, srcDec, dstDec, err := c.rates.GetRate(ctx, in.SourceAsset, in.DestAsset)
	if err != nil {
		return Entity{}, err
	}

	srcMinor, err := decimal.NewFromString(in.SourceAmount)
	if err != nil {
		return Entity{}, err
	}

	// Fee in source minor units: floor(srcMinor * feeBps / 10000)
	feeMinor := srcMinor.Mul(decimal.NewFromInt(c.feeBps)).Div(decimal.NewFromInt(10000)).Floor()
	netSrcMinor := srcMinor.Sub(feeMinor)
	if !netSrcMinor.IsPositive() {
		return Entity{}, fmt.Errorf("quote: amount too small to cover fee")
	}

	// Convert minor -> major -> apply FX rate -> convert to dest minor units (floor to avoid over-crediting)
	netSrcMajor := netSrcMinor.Shift(-srcDec)
	destMajor := netSrcMajor.Mul(rate)
	destMinor := destMajor.Shift(dstDec).Floor()

	q := Entity{
		ID:           id.NewQuote(),
		TenantID:     in.TenantID,
		SourceAsset:  in.SourceAsset,
		DestAsset:    in.DestAsset,
		SourceAmount: types.FromBigInt(srcMinor.BigInt()),
		DestAmount:   types.FromBigInt(destMinor.BigInt()),
		ExchangeRate: rate.StringFixed(8),
		FeeAmount:    types.FromBigInt(feeMinor.BigInt()),
		FeeAsset:     in.SourceAsset,
		ExpiresAt:    time.Now().UTC().Add(c.ttl),
		Status:       "ACTIVE",
	}

	if err := c.repo.Create(ctx, q); err != nil {
		return Entity{}, err
	}

	c.log.Info("fx quote locked",
		zap.String("quote_id", q.ID),
		zap.String("pair", q.SourceAsset+"->"+q.DestAsset),
		zap.String("rate", q.ExchangeRate),
		zap.String("dest_amount", q.DestAmount.String()),
	)
	return q, nil
}

func (c *Core) Get(ctx context.Context, quoteID string) (Entity, error) {
	return c.repo.GetByID(ctx, quoteID)
}

func (c *Core) Consume(ctx context.Context, quoteID string) (Entity, error) {
	q, err := c.repo.GetByID(ctx, quoteID)
	if err != nil {
		return Entity{}, err
	}
	if q.Status != "ACTIVE" {
		return Entity{}, ErrAlreadyConsumed
	}
	if time.Now().UTC().After(q.ExpiresAt) {
		return Entity{}, ErrExpired
	}
	if err := c.repo.MarkConsumed(ctx, quoteID); err != nil {
		return Entity{}, err
	}
	q.Status = "CONSUMED"
	return q, nil
}
