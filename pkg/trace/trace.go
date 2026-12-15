package trace

import (
	"context"

	"github.com/ndhaka007/payments/pkg/id"
)

const HeaderKey = "x-trace-id"

type traceKey struct{}

// New generates a 14-char correlation trace ID.
func New() string {
	return id.New("tr_")
}

// WithID attaches traceID to ctx.
func WithID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceKey{}, traceID)
}

// FromContext extracts the correlation trace ID from ctx (empty string if unset).
func FromContext(ctx context.Context) string {
	if v, ok := ctx.Value(traceKey{}).(string); ok {
		return v
	}
	return ""
}
