package validate

import (
	"errors"
	"math/big"
	"regexp"

	validation "github.com/go-ozzo/ozzo-validation/v4"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/shopspring/decimal"
)

var (
	assetCodeRe = regexp.MustCompile(`^[A-Z0-9_]{2,32}$`)
	shortIDRe   = regexp.MustCompile(`^[A-Za-z0-9_]{14}$`)
)

// AssetCode validates canonical asset codes like "USD", "EUR", "USDC_BASE".
var AssetCode = validation.Match(assetCodeRe).Error("must be a valid asset code (2-32 uppercase alphanumeric/underscore)")

// PositiveMinorUnits validates that a string is a strictly positive base-10 integer (no floats).
var PositiveMinorUnits = validation.By(func(value any) error {
	s, ok := value.(string)
	if !ok || s == "" {
		return errors.New("must be a non-empty integer string in minor units")
	}
	v, ok := new(big.Int).SetString(s, 10)
	if !ok || v.Sign() <= 0 {
		return errors.New("must be a strictly positive integer in minor units")
	}
	return nil
})

// PositiveDecimalRate validates an FX exchange rate string using exact shopspring/decimal.
var PositiveDecimalRate = validation.By(func(value any) error {
	s, ok := value.(string)
	if !ok || s == "" {
		return errors.New("must be a non-empty decimal string")
	}
	d, err := decimal.NewFromString(s)
	if err != nil || !d.IsPositive() {
		return errors.New("must be a strictly positive decimal rate")
	}
	return nil
})

// EntityID validates our VARCHAR(14) compact base62 IDs.
var EntityID = []validation.Rule{
	validation.Required,
	validation.Length(id.Length, id.Length),
	validation.Match(shortIDRe).Error("must be a valid 14-character entity ID"),
}
