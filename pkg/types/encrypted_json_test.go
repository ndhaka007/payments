package types_test

import (
	"strings"
	"testing"

	"github.com/ndhaka007/payments/pkg/crypto"
	"github.com/ndhaka007/payments/pkg/types"
)

type sampleDest struct {
	IBAN string `json:"iban"`
	Name string `json:"name"`
}

func TestEncryptedJSONRoundTrip(t *testing.T) {
	if _, err := crypto.InitDefault("unit-test-pii-secret"); err != nil {
		t.Fatalf("InitDefault failed: %v", err)
	}

	orig := types.EncryptedJSON[sampleDest]{
		Data: sampleDest{IBAN: "DE89370400440532013000", Name: "Acme GmbH"},
	}

	val, err := orig.Value()
	if err != nil {
		t.Fatalf("Value() failed: %v", err)
	}
	raw := string(val.([]byte))
	if strings.Contains(raw, "DE89370400440532013000") || strings.Contains(raw, "Acme") {
		t.Fatalf("PII leaked in plaintext DB value: %s", raw)
	}
	if !strings.Contains(raw, `"enc":"v1:`) {
		t.Fatalf("expected encrypted envelope, got: %s", raw)
	}

	var decoded types.EncryptedJSON[sampleDest]
	if err := decoded.Scan(val); err != nil {
		t.Fatalf("Scan() failed: %v", err)
	}
	if decoded.Data.IBAN != orig.Data.IBAN || decoded.Data.Name != orig.Data.Name {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", decoded.Data, orig.Data)
	}
}
