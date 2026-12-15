package payments

import (
	"errors"
	"fmt"
)

// Status represents the canonical lifecycle state of a Payment.
type Status string

const (
	StatusCreated                Status = "CREATED"
	StatusCompliancePending      Status = "COMPLIANCE_PENDING"
	StatusComplianceRejected     Status = "COMPLIANCE_REJECTED"
	StatusAwaitingCustomerAction Status = "AWAITING_CUSTOMER_ACTION"
	StatusFundsReserved          Status = "FUNDS_RESERVED"
	StatusFXConverting           Status = "FX_CONVERTING"
	StatusSubmittedToRail        Status = "SUBMITTED_TO_RAIL"
	StatusSettling               Status = "SETTLING"
	StatusCompleted              Status = "COMPLETED"
	StatusCompensating           Status = "COMPENSATING"
	StatusFailed                 Status = "FAILED"
	StatusReversed               Status = "REVERSED"
	StatusManualReview           Status = "MANUAL_REVIEW"
)

var ErrInvalidTransition = errors.New("payments: invalid state transition")

var allowedTransitions = map[Status][]Status{
	StatusCreated:                {StatusCompliancePending, StatusFundsReserved, StatusAwaitingCustomerAction, StatusFailed},
	StatusCompliancePending:      {StatusComplianceRejected, StatusAwaitingCustomerAction, StatusFundsReserved},
	StatusAwaitingCustomerAction: {StatusFundsReserved, StatusFailed},
	StatusFundsReserved:          {StatusFXConverting, StatusSubmittedToRail, StatusCompensating, StatusCompleted},
	StatusFXConverting:           {StatusSubmittedToRail, StatusCompensating},
	StatusSubmittedToRail:        {StatusSettling, StatusCompleted, StatusCompensating, StatusManualReview},
	StatusSettling:               {StatusCompleted, StatusCompensating, StatusManualReview},
	StatusCompensating:           {StatusFailed},
	StatusManualReview:           {StatusCompleted, StatusCompensating, StatusFailed},
	StatusCompleted:              {StatusReversed},
}

func CanTransition(from, to Status) bool {
	for _, s := range allowedTransitions[from] {
		if s == to {
			return true
		}
	}
	return false
}

func ValidateTransition(from, to Status) error {
	if !CanTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return nil
}
