package quote

import (
	validation "github.com/go-ozzo/ozzo-validation/v4"
	"github.com/ndhaka007/payments/pkg/validate"
)

func (in CreateInput) Validate() error {
	return validation.ValidateStruct(&in,
		validation.Field(&in.TenantID, validate.EntityID...),
		validation.Field(&in.SourceAsset, validation.Required, validate.AssetCode),
		validation.Field(&in.SourceAmount, validation.Required, validate.PositiveMinorUnits),
		validation.Field(&in.DestAsset, validation.Required, validate.AssetCode),
	)
}
