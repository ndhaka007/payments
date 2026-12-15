package legs

import (
	validation "github.com/go-ozzo/ozzo-validation/v4"
	"github.com/ndhaka007/payments/pkg/validate"
)

func (e Entity) Validate() error {
	return validation.ValidateStruct(&e,
		validation.Field(&e.ID, validate.EntityID...),
		validation.Field(&e.PaymentID, validate.EntityID...),
		validation.Field(&e.LegIndex, validation.Min(1)),
		validation.Field(&e.LegType, validation.Required, validation.In("PAYIN", "FX_BRIDGE", "PAYOUT", "REVERSAL")),
		validation.Field(&e.RailID, validation.Required, validation.Length(2, 64)),
		validation.Field(&e.ExternalRef, validation.Required, validation.Length(3, 64)),
		validation.Field(&e.AssetCode, validation.Required, validate.AssetCode),
	)
}
