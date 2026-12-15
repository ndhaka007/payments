package grpcserver

import (
	"context"
	"fmt"

	paymentsv1 "github.com/ndhaka007/payments/gen/payments/v1"
	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/idempotency"
	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/payment"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/internal/validation"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/money"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"time"
)

// Server implements paymentsv1.PaymentsServiceServer.
type Server struct {
	ledger   *ledger.Service
	payments *payment.Orchestrator
	registry *rail.Registry
}

func NewServer(ledgerSvc *ledger.Service, payments *payment.Orchestrator, registry *rail.Registry) *Server {
	return &Server{
		ledger:   ledgerSvc,
		payments: payments,
		registry: registry,
	}
}

// NewGRPCServer constructs a production grpc.Server with the full interceptor chain and health probe.
func NewGRPCServer(
	svc *Server,
	jwtMgr *auth.JWTManager,
	requireAuth bool,
	idemStore idempotency.Store,
	idemTTL time.Duration,
) *grpc.Server {
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			RecoveryInterceptor(),
			LoggingInterceptor(),
			JWTAuthInterceptor(jwtMgr, requireAuth),
			IdempotencyInterceptor(idemStore, idemTTL),
		),
	)

	paymentsv1.RegisterPaymentsServiceServer(srv, svc)

	// Standard Kubernetes gRPC health check
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus("payments.v1.PaymentsService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, healthSrv)

	return srv
}

func (s *Server) CreateAccount(ctx context.Context, req *paymentsv1.CreateAccountRequest) (*paymentsv1.AccountResponse, error) {
	in := validation.CreateAccountInput{
		Code:        req.Code,
		AssetCode:   req.AssetCode,
		AccountType: req.AccountType,
	}
	if err := in.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	accType := ledger.AccountType(req.AccountType)
	if accType == "" {
		accType = ledger.AccountTypeLiability
	}

	acc, err := s.ledger.CreateAccount(ctx, auth.TenantIDFromContext(ctx), req.Code, req.AssetCode, accType, req.AllowOverdraft)
	if err != nil {
		return nil, MapDomainError(err)
	}
	return &paymentsv1.AccountResponse{
		ID:            acc.ID,
		TenantID:      acc.TenantID,
		Code:          acc.Code,
		AssetCode:     acc.AssetCode,
		AccountType:   string(acc.AccountType),
		NormalBalance: string(acc.NormalBalance),
		Status:        acc.Status,
	}, nil
}

func (s *Server) Deposit(ctx context.Context, req *paymentsv1.DepositRequest) (*paymentsv1.JournalEntryResponse, error) {
	in := validation.DepositInput{
		AccountID: req.AccountID,
		Amount:    req.Amount,
		Asset:     req.Asset,
	}
	if err := in.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	amt, err := money.Parse(req.Amount, req.Asset)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	tenantID := auth.TenantIDFromContext(ctx)
	fundingAcc, err := s.ledger.GetOrCreateSystemAccount(
		ctx, tenantID,
		fmt.Sprintf("rail:funding:clearing:%s", req.Asset),
		req.Asset, ledger.AccountTypeAsset, true,
	)
	if err != nil {
		return nil, MapDomainError(err)
	}

	idemKey := idempotencyKeyFromMD(ctx)
	if idemKey == "" {
		idemKey = id.New("dp_")
	}

	entry, err := s.ledger.PostJournalEntry(ctx, ledger.PostJournalRequest{
		TenantID:       tenantID,
		IdempotencyKey: "deposit:" + idemKey,
		ReferenceType:  "DEPOSIT",
		ReferenceID:    req.AccountID,
		Description:    fmt.Sprintf("Deposit %s %s to %s", amt.String(), amt.Asset, req.AccountID),
		Postings: []ledger.PostingRequest{
			{AccountID: fundingAcc.ID, AssetCode: req.Asset, Direction: ledger.DirectionDebit, Amount: amt.Value},
			{AccountID: req.AccountID, AssetCode: req.Asset, Direction: ledger.DirectionCredit, Amount: amt.Value},
		},
	})
	if err != nil {
		return nil, MapDomainError(err)
	}

	return &paymentsv1.JournalEntryResponse{
		ID:            entry.ID,
		ReferenceType: entry.ReferenceType,
		ReferenceID:   entry.ReferenceID,
		Description:   entry.Description,
		PostingsCount: int32(len(entry.Postings)),
	}, nil
}

func (s *Server) GetBalance(ctx context.Context, req *paymentsv1.GetBalanceRequest) (*paymentsv1.BalanceResponse, error) {
	bal, err := s.ledger.GetBalance(ctx, req.AccountID)
	if err != nil {
		return nil, MapDomainError(err)
	}
	return &paymentsv1.BalanceResponse{
		AccountID:     bal.AccountID,
		AssetCode:     bal.AssetCode,
		PostedBalance: bal.PostedBalance.String(),
		Version:       bal.Version,
	}, nil
}

func (s *Server) CreatePayment(ctx context.Context, req *paymentsv1.CreatePaymentRequest) (*paymentsv1.PaymentResponse, error) {
	if req.Destination == nil {
		return nil, status.Error(codes.InvalidArgument, "destination is required")
	}
	in := validation.CreatePaymentInput{
		SourceAccountID: req.SourceAccountID,
		SourceAsset:     req.SourceAsset,
		SourceAmount:    req.SourceAmount,
		DestAsset:       req.DestAsset,
		DestAmount:      req.DestAmount,
		DestType:        req.Destination.Type,
		IBAN:            req.Destination.IBAN,
		AccountNumber:   req.Destination.AccountNumber,
		WalletAddress:   req.Destination.WalletAddress,
	}
	if err := in.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	srcAmt, err := money.Parse(req.SourceAmount, req.SourceAsset)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	destAsset := req.DestAsset
	if destAsset == "" {
		destAsset = req.SourceAsset
	}
	destAmt := srcAmt
	if req.DestAmount != "" {
		destAmt, err = money.Parse(req.DestAmount, destAsset)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}

	var quotePtr *string
	if req.QuoteID != "" {
		q := req.QuoteID
		quotePtr = &q
	}

	p, err := s.payments.ExecutePayment(ctx, payment.CreatePaymentRequest{
		TenantID:        auth.TenantIDFromContext(ctx),
		IdempotencyKey:  idempotencyKeyFromMD(ctx),
		SourceAccountID: req.SourceAccountID,
		SourceAsset:     req.SourceAsset,
		SourceAmount:    srcAmt.Value,
		DestAsset:       destAsset,
		DestAmount:      destAmt.Value,
		PreferredRailID: req.PreferredRailID,
		QuoteID:         quotePtr,
		Destination: rail.Destination{
			Type:            req.Destination.Type,
			AccountNumber:   req.Destination.AccountNumber,
			RoutingNumber:   req.Destination.RoutingNumber,
			IBAN:            req.Destination.IBAN,
			WalletAddress:   req.Destination.WalletAddress,
			BeneficiaryName: req.Destination.BeneficiaryName,
		},
	})
	if err != nil {
		return nil, MapDomainError(err)
	}
	return toProtoPayment(p), nil
}

func (s *Server) GetPayment(ctx context.Context, req *paymentsv1.GetPaymentRequest) (*paymentsv1.PaymentResponse, error) {
	p, err := s.payments.GetPayment(ctx, req.PaymentID)
	if err != nil {
		return nil, MapDomainError(err)
	}
	return toProtoPayment(p), nil
}

func (s *Server) ListRails(_ context.Context, _ *paymentsv1.ListRailsRequest) (*paymentsv1.ListRailsResponse, error) {
	adapters := s.registry.List()
	out := make([]*paymentsv1.RailCapability, 0, len(adapters))
	for _, a := range adapters {
		c := a.Capabilities()
		out = append(out, &paymentsv1.RailCapability{
			RailID:                 c.RailID,
			RailType:               string(c.RailType),
			SupportedAssets:        c.SupportedAssets,
			SupportsPayin:          c.SupportsPayin,
			SupportsPayout:         c.SupportsPayout,
			SupportsHostedRedirect: c.SupportsHostedRedirect,
			SettlementModel:        c.SettlementModel,
		})
	}
	return &paymentsv1.ListRailsResponse{Rails: out}, nil
}

func toProtoPayment(p payment.Payment) *paymentsv1.PaymentResponse {
	legs := make([]*paymentsv1.PaymentLeg, 0, len(p.Legs))
	for _, l := range p.Legs {
		legs = append(legs, &paymentsv1.PaymentLeg{
			ID:          l.ID,
			LegIndex:    int32(l.LegIndex),
			LegType:     l.LegType,
			RailID:      l.RailID,
			ExternalRef: l.ExternalRef,
			RailTxID:    l.RailTxID,
			AssetCode:   l.AssetCode,
			Amount:      l.Amount.String(),
			Status:      l.Status,
			FailureCode: l.FailureCode,
		})
	}
	return &paymentsv1.PaymentResponse{
		ID:              p.ID,
		TenantID:        p.TenantID,
		SourceAccountID: p.SourceAccountID,
		SourceAsset:     p.SourceAsset,
		SourceAmount:    p.SourceAmount.String(),
		DestAsset:       p.DestAsset,
		DestAmount:      p.DestAmount.String(),
		DestRailID:      p.DestRailID,
		Status:          string(p.Status),
		FailureReason:   p.FailureReason,
		Legs:            legs,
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
