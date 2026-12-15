package auth_test

import (
	"testing"
	"time"

	"github.com/ndhaka007/payments/internal/auth"
)

func TestJWTSignAndVerify(t *testing.T) {
	mgr := auth.NewJWTManager("payments-platform", "super-secret-key", 15*time.Minute)

	token, err := mgr.Sign("tn_0123456789a", "usr_admin", []string{"payments:write", "accounts:read"})
	if err != nil {
		t.Fatalf("sign failed: %v", err)
	}

	claims, err := mgr.Verify(token)
	if err != nil {
		t.Fatalf("verify failed: %v", err)
	}
	if claims.TenantID != "tn_0123456789a" || claims.ActorID != "usr_admin" {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	// Wrong secret must be rejected
	other := auth.NewJWTManager("payments-platform", "wrong-secret", 15*time.Minute)
	if _, err := other.Verify(token); err == nil {
		t.Fatal("expected verification failure with wrong secret")
	}
}
