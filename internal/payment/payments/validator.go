package payments

import (
	validation "github.com/go-ozzo/ozzo-validation/v4"
	"github.com/ndhaka007/payments/pkg/validate"
)

// Validate enforces Ozzo validation rules on CreateInput and its Destination.
func (in CreateInput) Validate() error {
	if err := validation.ValidateStruct(&in,
		validation.Field(&in.SourceAccountID, validate.EntityID...),
		validation.Field(&in.SourceAsset, validation.Required, validate.AssetCode),
		validation.Field(&in.SourceAmount, validation.Required, validate.PositiveMinorUnits),
		validation.Field(&in.DestAsset, validation.When(in.DestAsset != "", validate.AssetCode)),
		validation.Field(&in.DestAmount, validation.When(in.DestAmount != "", validate.PositiveMinorUnits)),
	); err != nil {
		return err
	}

	dest := in.Destination
	return validation.ValidateStruct(&dest,
		validation.Field(&dest.Type, validation.Required, validation.In("ACH", "IBAN", "UPI", "WALLET_EVM", "WALLET_SOL")),
		validation.Field(&dest.WalletAddress, validation.When(
			dest.Type == "WALLET_EVM" || dest.Type == "WALLET_SOL",
			validation.Required, validation.Length(20, 128),
		)),
		validation.Field(&dest.IBAN, validation.When(dest.Type == "IBAN", validation.Required, validation.Length(10, 34))),
		validation.Field(&dest.AccountNumber, validation.When(dest.Type == "ACH", validation.Required, validation.Length(4, 32))),
	)
}
