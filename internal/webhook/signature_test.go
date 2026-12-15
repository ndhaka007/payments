package webhook_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ndhaka007/payments/internal/webhook"
)

func TestHMACSignatureVerificationAndReplayWindow(t *testing.T) {
	secret := "whsec_test_secret_123"
	payload := []byte(`{"provider_event_id":"ev_1","external_ref":"py_1_L1","type":"SETTLED"}`)
	now := time.Now().UTC()

	sig := webhook.Sign(secret, now, payload)
	if err := webhook.VerifySignature(secret, sig, payload, now.Add(30*time.Second), 5*time.Minute); err != nil {
		t.Fatalf("expected valid signature, got: %v", err)
	}

	// Tampered payload must fail
	if err := webhook.VerifySignature(secret, sig, []byte(`{"tampered":true}`), now, 5*time.Minute); !errors.Is(err, webhook.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got: %v", err)
	}

	// Expired timestamp (> 5m) must fail replay check
	oldSig := webhook.Sign(secret, now.Add(-10*time.Minute), payload)
	if err := webhook.VerifySignature(secret, oldSig, payload, now, 5*time.Minute); !errors.Is(err, webhook.ErrReplayWindow) {
		t.Fatalf("expected ErrReplayWindow, got: %v", err)
	}

	// Missing signature header must fail
	if err := webhook.VerifySignature(secret, "", payload, now, 5*time.Minute); !errors.Is(err, webhook.ErrMissingSignature) {
		t.Fatalf("expected ErrMissingSignature, got: %v", err)
	}
}
