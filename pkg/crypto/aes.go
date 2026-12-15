package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
)

const keyVersionPrefix = "v1:"

var (
	ErrInvalidCiphertext = errors.New("crypto: invalid or tampered ciphertext")
	ErrCipherNotInit     = errors.New("crypto: default PII cipher not initialized")

	defaultMu     sync.RWMutex
	defaultCipher *Cipher
)

// Cipher performs authenticated AES-256-GCM encryption for PII fields at rest.
type Cipher struct {
	aead cipher.AEAD
}

// NewCipher creates an AES-256-GCM Cipher from a secret key string.
// The key is hashed with SHA-256 to guarantee a 32-byte (256-bit) AES key.
func NewCipher(secret string) (*Cipher, error) {
	if strings.TrimSpace(secret) == "" {
		return nil, errors.New("crypto: encryption secret must not be empty")
	}
	key := sha256.Sum256([]byte(secret))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, fmt.Errorf("crypto.NewCipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("crypto.NewGCM: %w", err)
	}
	return &Cipher{aead: aead}, nil
}

// InitDefault initializes the process-wide PII Cipher singleton.
func InitDefault(secret string) (*Cipher, error) {
	c, err := NewCipher(secret)
	if err != nil {
		return nil, err
	}
	defaultMu.Lock()
	defaultCipher = c
	defaultMu.Unlock()
	return c, nil
}

// Default returns the process-wide PII Cipher (nil if not initialized).
func Default() *Cipher {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	return defaultCipher
}

// Encrypt seals plaintext using AES-256-GCM with a fresh random 12-byte nonce
// and returns a versioned string `v1:<base64(nonce || ciphertext || tag)>`.
func (c *Cipher) Encrypt(plaintext []byte) (string, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("crypto.Encrypt nonce: %w", err)
	}
	sealed := c.aead.Seal(nonce, nonce, plaintext, nil)
	return keyVersionPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

// Decrypt verifies the GCM authentication tag and decrypts a `v1:<base64>` string.
func (c *Cipher) Decrypt(encoded string) ([]byte, error) {
	if !strings.HasPrefix(encoded, keyVersionPrefix) {
		return nil, ErrInvalidCiphertext
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(encoded, keyVersionPrefix))
	if err != nil {
		return nil, ErrInvalidCiphertext
	}
	nonceSize := c.aead.NonceSize()
	if len(raw) < nonceSize {
		return nil, ErrInvalidCiphertext
	}
	nonce, ciphertext := raw[:nonceSize], raw[nonceSize:]
	plaintext, err := c.aead.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, ErrInvalidCiphertext
	}
	return plaintext, nil
}

// Mask redacts sensitive PII strings (IBAN, account numbers, wallet addresses) for safe logging.
// Example: "DE89370400440532013000" -> "DE89**************3000"
func Mask(s string) string {
	n := len(s)
	if n == 0 {
		return ""
	}
	if n <= 4 {
		return strings.Repeat("*", n)
	}
	if n <= 8 {
		return strings.Repeat("*", n-4) + s[n-4:]
	}
	return s[:4] + strings.Repeat("*", n-8) + s[n-4:]
}
