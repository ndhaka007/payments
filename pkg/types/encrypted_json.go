package types

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"

	"github.com/ndhaka007/payments/pkg/crypto"
)

type encryptedEnvelope struct {
	Enc string `json:"enc"`
}

// EncryptedJSON[T] transparently encrypts a Go struct with AES-256-GCM before writing
// to a PostgreSQL JSONB column (`{"enc":"v1:..."}`) and decrypts it on Scan().
// Backward-compatible with plaintext JSON rows if crypto.Default() is unset in unit tests.
type EncryptedJSON[T any] struct {
	Data T
}

func (e EncryptedJSON[T]) Value() (driver.Value, error) {
	plain, err := json.Marshal(e.Data)
	if err != nil {
		return nil, err
	}
	c := crypto.Default()
	if c == nil {
		return plain, nil
	}
	sealed, err := c.Encrypt(plain)
	if err != nil {
		return nil, err
	}
	return json.Marshal(encryptedEnvelope{Enc: sealed})
}

func (e *EncryptedJSON[T]) Scan(src any) error {
	if src == nil {
		var zero T
		e.Data = zero
		return nil
	}
	var raw []byte
	switch v := src.(type) {
	case []byte:
		raw = v
	case string:
		raw = []byte(v)
	default:
		return fmt.Errorf("types.EncryptedJSON: unsupported scan type %T", src)
	}

	// Check if stored as an encrypted envelope {"enc":"v1:..."}
	var env encryptedEnvelope
	if err := json.Unmarshal(raw, &env); err == nil && env.Enc != "" {
		c := crypto.Default()
		if c == nil {
			return crypto.ErrCipherNotInit
		}
		plain, err := c.Decrypt(env.Enc)
		if err != nil {
			return err
		}
		return json.Unmarshal(plain, &e.Data)
	}

	// Fallback: plaintext JSON (legacy/dev rows)
	return json.Unmarshal(raw, &e.Data)
}
