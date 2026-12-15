package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var (
	ErrMissingSignature = errors.New("webhook: missing X-Signature header")
	ErrInvalidSignature = errors.New("webhook: invalid HMAC signature")
	ErrReplayWindow     = errors.New("webhook: signature timestamp outside allowed replay window")
)

const DefaultReplayWindow = 5 * time.Minute

// Sign computes an `X-Signature: t=<unix_ts>,v1=<hex_hmac_sha256>` header for webhook payloads.
func Sign(secret string, ts time.Time, payload []byte) string {
	tStr := strconv.FormatInt(ts.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tStr))
	mac.Write([]byte("."))
	mac.Write(payload)
	return fmt.Sprintf("t=%s,v1=%s", tStr, hex.EncodeToString(mac.Sum(nil)))
}

// VerifySignature validates an `X-Signature: t=<unix_ts>,v1=<hex_sig>` header using
// constant-time comparison and enforces a replay tolerance window (e.g. 5 minutes).
func VerifySignature(secret, header string, payload []byte, now time.Time, tolerance time.Duration) error {
	if secret == "" {
		return nil // Signature verification disabled when no secret is configured
	}
	if strings.TrimSpace(header) == "" {
		return ErrMissingSignature
	}
	if tolerance <= 0 {
		tolerance = DefaultReplayWindow
	}

	var tsStr, sigHex string
	for _, part := range strings.Split(header, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "t":
			tsStr = kv[1]
		case "v1":
			sigHex = kv[1]
		}
	}
	if tsStr == "" || sigHex == "" {
		return ErrInvalidSignature
	}

	unixTS, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return ErrInvalidSignature
	}
	signedAt := time.Unix(unixTS, 0)
	diff := now.Sub(signedAt)
	if diff < 0 {
		diff = -diff
	}
	if diff > tolerance {
		return ErrReplayWindow
	}

	gotSig, err := hex.DecodeString(sigHex)
	if err != nil {
		return ErrInvalidSignature
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tsStr))
	mac.Write([]byte("."))
	mac.Write(payload)
	expectedSig := mac.Sum(nil)

	if !hmac.Equal(gotSig, expectedSig) {
		return ErrInvalidSignature
	}
	return nil
}
