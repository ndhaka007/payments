package journal

import (
	validation "github.com/go-ozzo/ozzo-validation/v4"
	"github.com/ndhaka007/payments/pkg/validate"
)

func (e Entity) Validate() error {
	return validation.ValidateStruct(&e,
		validation.Field(&e.TenantID, validate.EntityID...),
		validation.Field(&e.ReferenceType, validation.Required, validation.Length(2, 32)),
		validation.Field(&e.ReferenceID, validate.EntityID...),
	)
}
