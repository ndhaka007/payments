package account

import (
	validation "github.com/go-ozzo/ozzo-validation/v4"
	"github.com/ndhaka007/payments/pkg/validate"
)

// Validate enforces Ozzo validation rules on CreateInput.
func (in CreateInput) Validate() error {
	return validation.ValidateStruct(&in,
		validation.Field(&in.TenantID, validate.EntityID...),
		validation.Field(&in.Code, validation.Required, validation.Length(3, 128)),
		validation.Field(&in.AssetCode, validation.Required, validate.AssetCode),
		validation.Field(&in.AccountType, validation.In(
			Type(""), TypeAsset, TypeLiability, TypeEquity, TypeRevenue, TypeExpense,
		)),
	)
}
