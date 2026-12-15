package id

import (
	"crypto/rand"
	"math/big"
)

const (
	// Length is fixed at 14 characters to match VARCHAR(14) primary keys across PostgreSQL.
	Length   = 14
	alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

var alphabetLen = big.NewInt(int64(len(alphabet)))

// New generates a cryptographically random 14-character base62 ID.
// With an optional prefix (e.g. "pay_", "acc_", "je_"), the total length is still strictly <= 14.
func New(prefix string) string {
	if len(prefix) >= Length {
		return prefix[:Length]
	}
	remaining := Length - len(prefix)
	buf := make([]byte, remaining)
	for i := 0; i < remaining; i++ {
		n, err := rand.Int(rand.Reader, alphabetLen)
		if err != nil {
			panic("id: crypto/rand failed: " + err.Error())
		}
		buf[i] = alphabet[n.Int64()]
	}
	return prefix + string(buf)
}

// Convenience constructors for domain entities (all strictly 14 chars).
func NewAccount() string { return New("ac_") }
func NewPayment() string { return New("py_") }
func NewLeg() string     { return New("lg_") }
func NewJournal() string { return New("je_") }
func NewPosting() string { return New("ps_") }
func NewQuote() string   { return New("qt_") }
func NewOutbox() string  { return New("ob_") }
func NewHistory() string { return New("hs_") }
func NewTenant() string  { return New("tn_") }
