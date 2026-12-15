package payments_test

import (
	"testing"

	"github.com/ndhaka007/payments/internal/payment/payments"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/pkg/id"
)

func TestCreateInputValidation(t *testing.T) {
	valid := payments.CreateInput{
		SourceAccountID: id.NewAccount(),
		SourceAsset:     "USD",
		SourceAmount:    "10000",
		DestAsset:       "USDC_BASE",
		DestAmount:      "100000000",
		Destination: rail.Destination{
			Type:          "WALLET_EVM",
			WalletAddress: "0x71C7656EC7ab88b098defB751B7401B5f6d8976F",
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid input, got: %v", err)
	}

	// Float amount rejected
	badFloat := valid
	badFloat.SourceAmount = "100.50"
	if err := badFloat.Validate(); err == nil {
		t.Fatal("expected float amount to fail validation")
	}

	// Non-14-char account ID rejected
	badID := valid
	badID.SourceAccountID = "short_id"
	if err := badID.Validate(); err == nil {
		t.Fatal("expected invalid 14-char account ID to fail validation")
	}

	// Missing wallet address for WALLET_EVM rejected
	badWallet := valid
	badWallet.Destination.WalletAddress = ""
	if err := badWallet.Validate(); err == nil {
		t.Fatal("expected missing wallet address to fail validation")
	}
}

func TestStateMachineRejectsIllegalTransitions(t *testing.T) {
	if err := payments.ValidateTransition(payments.StatusCreated, payments.StatusCompleted); err == nil {
		t.Fatal("expected CREATED -> COMPLETED to be rejected")
	}
	if err := payments.ValidateTransition(payments.StatusCreated, payments.StatusFundsReserved); err != nil {
		t.Fatalf("expected CREATED -> FUNDS_RESERVED to be allowed, got %v", err)
	}
}
