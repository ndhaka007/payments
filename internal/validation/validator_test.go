package validation_test

import (
	"testing"

	"github.com/ndhaka007/payments/internal/validation"
	"github.com/ndhaka007/payments/pkg/id"
)

func TestOzzoValidationRules(t *testing.T) {
	validAccID := id.NewAccount()

	okPay := validation.CreatePaymentInput{
		SourceAccountID: validAccID,
		SourceAsset:     "USD",
		SourceAmount:    "10000",
		DestAsset:       "USDC_BASE",
		DestAmount:      "100000000",
		DestType:        "WALLET_EVM",
		WalletAddress:   "0x71C7656EC7ab88b098defB751B7401B5f6d8976F",
	}
	if err := okPay.Validate(); err != nil {
		t.Fatalf("expected valid payment input, got: %v", err)
	}

	// Float amount must be rejected
	badFloat := okPay
	badFloat.SourceAmount = "100.50"
	if err := badFloat.Validate(); err == nil {
		t.Fatal("expected float amount to be rejected")
	}

	// Wrong ID length (!= 14) must be rejected
	badID := okPay
	badID.SourceAccountID = "short_id"
	if err := badID.Validate(); err == nil {
		t.Fatal("expected non-14-char account ID to be rejected")
	}

	// Missing wallet address for WALLET_EVM must be rejected
	badWallet := okPay
	badWallet.WalletAddress = ""
	if err := badWallet.Validate(); err == nil {
		t.Fatal("expected missing wallet address to be rejected")
	}
}
