package validation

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

// PositiveMinorUnits validates that a string is a strictly positive base-10 integer (no decimals/floats).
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

// CreateAccountInput is validated via Ozzo before touching the ledger service.
type CreateAccountInput struct {
	Code        string
	AssetCode   string
	AccountType string
}

func (in CreateAccountInput) Validate() error {
	return validation.ValidateStruct(&in,
		validation.Field(&in.Code, validation.Required, validation.Length(3, 128)),
		validation.Field(&in.AssetCode, validation.Required, validation.Match(assetCodeRe)),
		validation.Field(&in.AccountType, validation.In("", "ASSET", "LIABILITY", "EQUITY", "REVENUE", "EXPENSE")),
	)
}

// DepositInput validates an inbound deposit request.
type DepositInput struct {
	AccountID string
	Amount    string
	Asset     string
}

func (in DepositInput) Validate() error {
	return validation.ValidateStruct(&in,
		validation.Field(&in.AccountID, EntityID...),
		validation.Field(&in.Amount, validation.Required, PositiveMinorUnits),
		validation.Field(&in.Asset, validation.Required, validation.Match(assetCodeRe)),
	)
}

// CreatePaymentInput validates a domestic, stablecoin, or cross-border payment request.
type CreatePaymentInput struct {
	SourceAccountID string
	SourceAsset     string
	SourceAmount    string
	DestAsset       string
	DestAmount      string
	DestType        string
	IBAN            string
	AccountNumber   string
	WalletAddress   string
}

func (in CreatePaymentInput) Validate() error {
	return validation.ValidateStruct(&in,
		validation.Field(&in.SourceAccountID, EntityID...),
		validation.Field(&in.SourceAsset, validation.Required, validation.Match(assetCodeRe)),
		validation.Field(&in.SourceAmount, validation.Required, PositiveMinorUnits),
		validation.Field(&in.DestAsset, validation.When(in.DestAsset != "", validation.Match(assetCodeRe))),
		validation.Field(&in.DestAmount, validation.When(in.DestAmount != "", PositiveMinorUnits)),
		validation.Field(&in.DestType, validation.Required, validation.In("ACH", "IBAN", "UPI", "WALLET_EVM", "WALLET_SOL")),
		validation.Field(&in.WalletAddress, validation.When(
			in.DestType == "WALLET_EVM" || in.DestType == "WALLET_SOL",
			validation.Required, validation.Length(20, 128),
		)),
		validation.Field(&in.IBAN, validation.When(in.DestType == "IBAN", validation.Required, validation.Length(10, 34))),
		validation.Field(&in.AccountNumber, validation.When(in.DestType == "ACH", validation.Required, validation.Length(4, 32))),
	)
}
