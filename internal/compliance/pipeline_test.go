package compliance_test

import (
	"context"
	"math/big"
	"testing"

	"github.com/ndhaka007/payments/internal/compliance"
	"github.com/ndhaka007/payments/internal/rail"
)

func TestCompliancePipelineRules(t *testing.T) {
	ctx := context.Background()
	pipe := compliance.NewPipeline(
		compliance.NewSanctionsRule([]string{"0xBAD0000000000000000000000000000000000000"}, []string{"OFAC Blocked"}),
		compliance.NewAmountLimitRule(
			map[string]*big.Int{"USD": big.NewInt(1_000_000)}, // > $10,000 -> REVIEW
			map[string]*big.Int{"USD": big.NewInt(5_000_000)}, // > $50,000 -> DENY
		),
	)

	// 1. Clean normal payment -> ALLOW
	res, err := pipe.Evaluate(ctx, compliance.Request{
		SourceAsset: "USD", SourceAmount: big.NewInt(10000),
		Destination: rail.Destination{Type: "ACH", BeneficiaryName: "Alice"},
	})
	if err != nil || res.Decision != compliance.DecisionAllow {
		t.Fatalf("expected ALLOW, got %+v (err=%v)", res, err)
	}

	// 2. Sanctioned wallet -> DENY
	res, _ = pipe.Evaluate(ctx, compliance.Request{
		SourceAsset: "USD", SourceAmount: big.NewInt(10000),
		Destination: rail.Destination{Type: "WALLET_EVM", WalletAddress: "0xbad0000000000000000000000000000000000000"},
	})
	if res.Decision != compliance.DecisionDeny {
		t.Fatalf("expected DENY for sanctioned wallet, got %+v", res)
	}

	// 3. Above review threshold -> REVIEW
	res, _ = pipe.Evaluate(ctx, compliance.Request{
		SourceAsset: "USD", SourceAmount: big.NewInt(2_000_000),
		Destination: rail.Destination{Type: "ACH", BeneficiaryName: "Bob"},
	})
	if res.Decision != compliance.DecisionReview {
		t.Fatalf("expected REVIEW for high-value tx, got %+v", res)
	}

	// 4. Above hard limit -> DENY
	res, _ = pipe.Evaluate(ctx, compliance.Request{
		SourceAsset: "USD", SourceAmount: big.NewInt(6_000_000),
		Destination: rail.Destination{Type: "ACH", BeneficiaryName: "Bob"},
	})
	if res.Decision != compliance.DecisionDeny {
		t.Fatalf("expected DENY above hard max, got %+v", res)
	}
}
