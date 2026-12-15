package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	ErrMissingToken = errors.New("auth: missing bearer token")
	ErrInvalidToken = errors.New("auth: invalid or expired token")
)

type claimsKey struct{}

// Claims represents the authenticated tenant & actor extracted from a verified JWT.
type Claims struct {
	TenantID string   `json:"tenant_id"`
	ActorID  string   `json:"actor_id"`
	Scopes   []string `json:"scopes,omitempty"`
	jwt.RegisteredClaims
}

// JWTManager signs and verifies HMAC-SHA256 JWTs (swap SigningMethod to RS256/EdDSA for KMS/JWKS).
type JWTManager struct {
	issuer string
	secret []byte
	ttl    time.Duration
}

func NewJWTManager(issuer, secret string, ttl time.Duration) *JWTManager {
	if ttl <= 0 {
		ttl = time.Hour
	}
	return &JWTManager{
		issuer: issuer,
		secret: []byte(secret),
		ttl:    ttl,
	}
}

// Sign mints a signed JWT for a tenant & actor.
func (m *JWTManager) Sign(tenantID, actorID string, scopes []string) (string, error) {
	now := time.Now().UTC()
	claims := Claims{
		TenantID: tenantID,
		ActorID:  actorID,
		Scopes:   scopes,
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    m.issuer,
			Subject:   actorID,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(m.ttl)),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return tok.SignedString(m.secret)
}

// Verify parses and validates the JWT signature, issuer, and expiration.
func (m *JWTManager) Verify(tokenStr string) (*Claims, error) {
	if tokenStr == "" {
		return nil, ErrMissingToken
	}
	tok, err := jwt.ParseWithClaims(tokenStr, &Claims{}, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return m.secret, nil
	}, jwt.WithIssuer(m.issuer))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	claims, ok := tok.Claims.(*Claims)
	if !ok || !tok.Valid || claims.TenantID == "" {
		return nil, ErrInvalidToken
	}
	return claims, nil
}

// WithClaims stores verified JWT claims in context.
func WithClaims(ctx context.Context, c *Claims) context.Context {
	return context.WithValue(ctx, claimsKey{}, c)
}

// ClaimsFromContext retrieves verified JWT claims from context.
func ClaimsFromContext(ctx context.Context) (*Claims, bool) {
	c, ok := ctx.Value(claimsKey{}).(*Claims)
	return c, ok
}

// TenantIDFromContext returns the verified tenant ID or a default fallback when auth is disabled.
func TenantIDFromContext(ctx context.Context) string {
	if c, ok := ClaimsFromContext(ctx); ok && c.TenantID != "" {
		return c.TenantID
	}
	return "tn_default0001"
}
