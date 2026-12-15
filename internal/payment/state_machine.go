package payment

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

var ErrInvalidTransition = errors.New("payment: invalid state transition")

// allowedTransitions defines the explicit Finite State Machine (FSM) for Payment lifecycles.
var allowedTransitions = map[Status][]Status{
	StatusCreated: {
		StatusCompliancePending,
		StatusFundsReserved,
		StatusAwaitingCustomerAction,
		StatusFailed,
	},
	StatusCompliancePending: {
		StatusComplianceRejected,
		StatusAwaitingCustomerAction,
		StatusFundsReserved,
	},
	StatusAwaitingCustomerAction: {
		StatusFundsReserved,
		StatusFailed,
	},
	StatusFundsReserved: {
		StatusFXConverting,
		StatusSubmittedToRail,
		StatusCompensating,
		StatusCompleted,
	},
	StatusFXConverting: {
		StatusSubmittedToRail,
		StatusCompensating,
	},
	StatusSubmittedToRail: {
		StatusSettling,
		StatusCompleted,
		StatusCompensating,
		StatusManualReview,
	},
	StatusSettling: {
		StatusCompleted,
		StatusCompensating,
		StatusManualReview,
	},
	StatusCompensating: {
		StatusFailed,
	},
	StatusManualReview: {
		StatusCompleted,
		StatusCompensating,
		StatusFailed,
	},
	StatusCompleted: {
		StatusReversed,
	},
}

// CanTransition returns true if moving from -> to is permitted by the State Machine.
func CanTransition(from, to Status) bool {
	allowed, ok := allowedTransitions[from]
	if !ok {
		return false
	}
	for _, s := range allowed {
		if s == to {
			return true
		}
	}
	return false
}

// ValidateTransition returns an error if moving from -> to is illegal.
func ValidateTransition(from, to Status) error {
	if !CanTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return nil
}
