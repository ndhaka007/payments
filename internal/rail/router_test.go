package rail_test

import (
	"context"
	"testing"
	"time"

	"github.com/ndhaka007/payments/internal/rail"
)

func TestFactoryRegistryAndSmartRouterCircuitBreaker(t *testing.T) {
	ctx := context.Background()
	reg := rail.NewRegistry()
	reg.RegisterFactory(rail.RailTypeBankAPI, rail.NewMockBankAdapter)
	reg.RegisterFactory(rail.RailTypeStablecoin, rail.NewMockStablecoinAdapter)

	_, err := reg.BuildAndRegister(rail.AdapterConfig{
		RailID:   "bank_primary",
		RailType: rail.RailTypeBankAPI,
		Assets:   []string{"USD"},
		Priority: 10,
	})
	if err != nil {
		t.Fatalf("build primary: %v", err)
	}
	_, err = reg.BuildAndRegister(rail.AdapterConfig{
		RailID:   "bank_backup",
		RailType: rail.RailTypeBankAPI,
		Assets:   []string{"USD"},
		Priority: 5,
	})
	if err != nil {
		t.Fatalf("build backup: %v", err)
	}

	router := rail.NewSmartRouter(reg)

	// 1. Healthy state: primary rail wins due to higher priority.
	cands, err := router.Route(ctx, rail.RouteRequest{Asset: "USD", RequirePayout: true})
	if err != nil || len(cands) != 2 {
		t.Fatalf("expected 2 candidates, got %d (err=%v)", len(cands), err)
	}
	if cands[0].Adapter.Capabilities().RailID != "bank_primary" {
		t.Fatalf("expected bank_primary first, got %s", cands[0].Adapter.Capabilities().RailID)
	}

	// 2. Trip circuit breaker on bank_primary (3 consecutive failures).
	for i := 0; i < 3; i++ {
		router.RecordOutcome(ctx, "bank_primary", false, 50*time.Millisecond)
	}

	// 3. Router must automatically exclude bank_primary (OPEN) and route to bank_backup.
	candsAfter, err := router.Route(ctx, rail.RouteRequest{Asset: "USD", RequirePayout: true})
	if err != nil {
		t.Fatalf("route after outage failed: %v", err)
	}
	if len(candsAfter) != 1 || candsAfter[0].Adapter.Capabilities().RailID != "bank_backup" {
		t.Fatalf("expected only bank_backup after primary tripped, got %+v", candsAfter)
	}
}
