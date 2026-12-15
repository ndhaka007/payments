package crypto_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/ndhaka007/payments/pkg/crypto"
)

func TestAES256GCMEncryptDecryptAndMask(t *testing.T) {
	c, err := crypto.NewCipher("test-pii-master-key-32bytes")
	if err != nil {
		t.Fatalf("NewCipher failed: %v", err)
	}

	plaintext := []byte(`{"iban":"DE89370400440532013000","beneficiary_name":"Acme GmbH"}`)

	enc1, err := c.Encrypt(plaintext)
	if err != nil {
		t.Fatalf("Encrypt failed: %v", err)
	}
	enc2, err := c.Encrypt(plaintext)
	if err != nil {
		t.Fatalf("second Encrypt failed: %v", err)
	}
	// Random nonce guarantees identical plaintexts produce different ciphertexts
	if enc1 == enc2 {
		t.Fatal("expected distinct ciphertexts due to random nonces")
	}

	dec, err := c.Decrypt(enc1)
	if err != nil {
		t.Fatalf("Decrypt failed: %v", err)
	}
	if !bytes.Equal(dec, plaintext) {
		t.Fatalf("decrypted mismatch: got %s, want %s", dec, plaintext)
	}

	// Tampered ciphertext must fail authentication tag check
	tampered := enc1[:len(enc1)-2] + "AA"
	if _, err := c.Decrypt(tampered); !errors.Is(err, crypto.ErrInvalidCiphertext) {
		t.Fatalf("expected ErrInvalidCiphertext on tampered data, got %v", err)
	}

	// Wrong key must fail decryption
	wrongKey, _ := crypto.NewCipher("different-secret-key")
	if _, err := wrongKey.Decrypt(enc1); !errors.Is(err, crypto.ErrInvalidCiphertext) {
		t.Fatalf("expected ErrInvalidCiphertext with wrong key, got %v", err)
	}

	// Verify PII log masking
	if got := crypto.Mask("DE89370400440532013000"); got != "DE89**************3000" {
		t.Fatalf("unexpected mask: %s", got)
	}
	if got := crypto.Mask("123456789"); got != "1234*6789" {
		t.Fatalf("unexpected mask for 9-char acct: %s", got)
	}
}
