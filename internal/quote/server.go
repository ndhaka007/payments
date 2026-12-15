package quote

import (
	"context"
	"errors"
	"time"

	quotev1 "github.com/ndhaka007/payments/gen/quote/v1"
	"github.com/ndhaka007/payments/internal/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server implements quotev1.QuoteServiceServer directly inside the quote domain package.
type Server struct {
	quotev1.UnimplementedQuoteServiceServer
	core *Core
}

func NewServer(core *Core) *Server {
	return &Server{core: core}
}

func (s *Server) CreateQuote(ctx context.Context, req *quotev1.CreateQuoteRequest) (*quotev1.QuoteResponse, error) {
	if req.GetSource() == nil {
		return nil, status.Error(codes.InvalidArgument, "source money is required")
	}
	q, err := s.core.Create(ctx, CreateInput{
		TenantID:     auth.TenantIDFromContext(ctx),
		SourceAsset:  req.GetSource().GetAsset(),
		SourceAmount: req.GetSource().GetAmount(),
		DestAsset:    req.GetDestAsset(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return toProto(q), nil
}

func (s *Server) GetQuote(ctx context.Context, req *quotev1.GetQuoteRequest) (*quotev1.QuoteResponse, error) {
	q, err := s.core.Get(ctx, req.GetQuoteId())
	if err != nil {
		return nil, mapError(err)
	}
	return toProto(q), nil
}

func toProto(q Entity) *quotev1.QuoteResponse {
	return &quotev1.QuoteResponse{
		Id:                 q.ID,
		TenantId:           q.TenantID,
		SourceAsset:        q.SourceAsset,
		DestAsset:          q.DestAsset,
		SourceAmount:       q.SourceAmount.String(),
		DestAmount:         q.DestAmount.String(),
		ExchangeRate:       q.ExchangeRate,
		FeeAmount:          q.FeeAmount.String(),
		FeeAsset:           q.FeeAsset,
		Status:             q.Status,
		ExpiresAtRfc3339:   q.ExpiresAt.UTC().Format(time.RFC3339),
	}
}

func mapError(err error) error {
	switch {
	case errors.Is(err, ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ErrExpired), errors.Is(err, ErrAlreadyConsumed):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.InvalidArgument, err.Error())
	}
}
