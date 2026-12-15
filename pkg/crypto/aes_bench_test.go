package crypto_test

import (
	"testing"

	"github.com/ndhaka007/payments/pkg/crypto"
)

func BenchmarkAES256GCMEncryptDecrypt(b *testing.B) {
	c, err := crypto.NewCipher("bench-master-key-32-bytes-long")
	if err != nil {
		b.Fatal(err)
	}
	payload := []byte(`{"type":"IBAN","iban":"DE89370400440532013000","beneficiary_name":"Acme GmbH"}`)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		enc, err := c.Encrypt(payload)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := c.Decrypt(enc); err != nil {
			b.Fatal(err)
		}
	}
}
