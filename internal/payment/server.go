package payment

import (
	"context"
	"errors"
	"time"

	paymentv1 "github.com/ndhaka007/payments/gen/payment/v1"
	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/compliance"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/payment/payments"
	"github.com/ndhaka007/payments/internal/rail"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Server implements paymentv1.PaymentServiceServer directly inside the payment domain package.
type Server struct {
	paymentv1.UnimplementedPaymentServiceServer
	core *Core
}

func NewServer(core *Core) *Server {
	return &Server{core: core}
}

func (s *Server) CreatePayment(ctx context.Context, req *paymentv1.CreatePaymentRequest) (*paymentv1.PaymentResponse, error) {
	if req.GetSource() == nil || req.GetDestination() == nil {
		return nil, status.Error(codes.InvalidArgument, "source money and destination are required")
	}

	destAsset := req.GetSource().GetAsset()
	destAmtStr := ""
	if req.GetDestinationAmount() != nil {
		if req.GetDestinationAmount().GetAsset() != "" {
			destAsset = req.GetDestinationAmount().GetAsset()
		}
		destAmtStr = req.GetDestinationAmount().GetAmount()
	}

	var quotePtr *string
	if req.GetQuoteId() != "" {
		q := req.GetQuoteId()
		quotePtr = &q
	}

	details, err := s.core.Execute(ctx, payments.CreateInput{
		TenantID:        auth.TenantIDFromContext(ctx),
		IdempotencyKey:  idempotencyKeyFromMD(ctx),
		SourceAccountID: req.GetSourceAccountId(),
		SourceAsset:     req.GetSource().GetAsset(),
		SourceAmount:    req.GetSource().GetAmount(),
		DestAsset:       destAsset,
		DestAmount:      destAmtStr,
		PreferredRailID: req.GetPreferredRailId(),
		QuoteID:         quotePtr,
		Destination: rail.Destination{
			Type:            req.GetDestination().GetType(),
			AccountNumber:   req.GetDestination().GetAccountNumber(),
			RoutingNumber:   req.GetDestination().GetRoutingNumber(),
			IBAN:            req.GetDestination().GetIban(),
			WalletAddress:   req.GetDestination().GetWalletAddress(),
			BeneficiaryName: req.GetDestination().GetBeneficiaryName(),
		},
	})
	if err != nil {
		return nil, mapError(err)
	}
	return toProtoPayment(details), nil
}

func (s *Server) CreatePayin(ctx context.Context, req *paymentv1.CreatePayinRequest) (*paymentv1.PayinResponse, error) {
	if req.GetMoney() == nil {
		return nil, status.Error(codes.InvalidArgument, "money is required")
	}
	res, err := s.core.CreatePayin(ctx, PayinInput{
		TenantID:             auth.TenantIDFromContext(ctx),
		IdempotencyKey:       idempotencyKeyFromMD(ctx),
		DestinationAccountID: req.GetDestinationAccountId(),
		Asset:                req.GetMoney().GetAsset(),
		Amount:               req.GetMoney().GetAmount(),
		PreferredRailID:      req.GetPreferredRailId(),
		RequireHostedPage:    req.GetRequireHostedPage(),
		ReturnURL:            req.GetReturnUrl(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &paymentv1.PayinResponse{
		PaymentId:        res.PaymentID,
		Status:           string(res.Status),
		RailId:           res.RailID,
		InstructionType:  res.Instructions.Type,
		RedirectUrl:      res.Instructions.RedirectURL,
		DepositAddress:   res.Instructions.DepositAddress,
		ReferenceCode:    res.Instructions.ReferenceCode,
		ExpiresAtRfc3339: res.Instructions.ExpiresAt.UTC().Format(time.RFC3339),
	}, nil
}

func (s *Server) RefundPayment(ctx context.Context, req *paymentv1.RefundPaymentRequest) (*paymentv1.PaymentResponse, error) {
	details, err := s.core.Refund(ctx, auth.TenantIDFromContext(ctx), req.GetPaymentId(), idempotencyKeyFromMD(ctx), req.GetReason())
	if err != nil {
		return nil, mapError(err)
	}
	return toProtoPayment(details), nil
}

func (s *Server) GetPayment(ctx context.Context, req *paymentv1.GetPaymentRequest) (*paymentv1.PaymentResponse, error) {
	details, err := s.core.Get(ctx, req.GetPaymentId())
	if err != nil {
		return nil, mapError(err)
	}
	return toProtoPayment(details), nil
}

func toProtoPayment(d Details) *paymentv1.PaymentResponse {
	legList := make([]*paymentv1.PaymentLeg, 0, len(d.Legs))
	for _, l := range d.Legs {
		legList = append(legList, &paymentv1.PaymentLeg{
			Id:          l.ID,
			LegIndex:    int32(l.LegIndex),
			LegType:     l.LegType,
			RailId:      l.RailID,
			ExternalRef: l.ExternalRef,
			RailTxId:    l.RailTxID,
			AssetCode:   l.AssetCode,
			Amount:      l.Amount.String(),
			Status:      l.Status,
			FailureCode: l.FailureCode,
		})
	}
	p := d.Payment
	return &paymentv1.PaymentResponse{
		Id:              p.ID,
		TenantId:        p.TenantID,
		SourceAccountId: p.SourceAccountID,
		SourceAsset:     p.SourceAsset,
		SourceAmount:    p.SourceAmount.String(),
		DestAsset:       p.DestAsset,
		DestAmount:      p.DestAmount.String(),
		DestRailId:      p.DestRailID,
		Status:          string(p.Status),
		FailureReason:   p.FailureReason,
		Legs:            legList,
	}
}

func mapError(err error) error {
	switch {
	case errors.Is(err, payments.ErrNotFound), errors.Is(err, account.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, compliance.ErrDenied):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, account.ErrInsufficientFunds):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, payments.ErrOptimisticLockFail):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, payments.ErrInvalidTransition):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return status.Error(codes.InvalidArgument, err.Error())
	}
}

func idempotencyKeyFromMD(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get("idempotency-key")
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}
