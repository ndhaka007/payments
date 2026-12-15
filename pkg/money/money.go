package money

import (
	"errors"
	"fmt"
	"math/big"
)

var (
	ErrInvalidAmount  = errors.New("money: invalid integer amount")
	ErrNonPositive    = errors.New("money: amount must be strictly positive")
	ErrAssetMismatch  = errors.New("money: cannot combine different assets")
)

// Amount represents an exact monetary value in smallest atomic units (minor units).
// Example: $10.50 USD is stored as 1050 (asset="USD"), 1 USDC is 1000000 (asset="USDC_BASE").
// Floating point arithmetic is NEVER used.
type Amount struct {
	Value *big.Int
	Asset string
}

// Parse parses a base-10 integer string into an exact Amount.
func Parse(raw string, asset string) (Amount, error) {
	if asset == "" {
		return Amount{}, fmt.Errorf("%w: empty asset", ErrInvalidAmount)
	}
	v, ok := new(big.Int).SetString(raw, 10)
	if !ok {
		return Amount{}, fmt.Errorf("%w: %q", ErrInvalidAmount, raw)
	}
	return Amount{Value: v, Asset: asset}, nil
}

// FromInt64 creates an exact Amount from an int64 minor-unit value.
func FromInt64(v int64, asset string) Amount {
	return Amount{Value: big.NewInt(v), Asset: asset}
}

// IsPositive returns true if Value > 0.
func (a Amount) IsPositive() bool {
	return a.Value != nil && a.Value.Sign() > 0
}

// IsNegative returns true if Value < 0.
func (a Amount) IsNegative() bool {
	return a.Value != nil && a.Value.Sign() < 0
}

// Add returns a + b, validating asset equality.
func (a Amount) Add(b Amount) (Amount, error) {
	if a.Asset != b.Asset {
		return Amount{}, fmt.Errorf("%w: %s vs %s", ErrAssetMismatch, a.Asset, b.Asset)
	}
	return Amount{
		Value: new(big.Int).Add(a.Value, b.Value),
		Asset: a.Asset,
	}, nil
}

// Sub returns a - b, validating asset equality.
func (a Amount) Sub(b Amount) (Amount, error) {
	if a.Asset != b.Asset {
		return Amount{}, fmt.Errorf("%w: %s vs %s", ErrAssetMismatch, a.Asset, b.Asset)
	}
	return Amount{
		Value: new(big.Int).Sub(a.Value, b.Value),
		Asset: a.Asset,
	}, nil
}

// String returns the canonical base-10 string of the atomic integer value.
func (a Amount) String() string {
	if a.Value == nil {
		return "0"
	}
	return a.Value.String()
}
