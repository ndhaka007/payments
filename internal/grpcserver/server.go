package grpcserver

import (
	"time"

	ledgerv1 "github.com/ndhaka007/payments/gen/ledger/v1"
	paymentv1 "github.com/ndhaka007/payments/gen/payment/v1"
	quotev1 "github.com/ndhaka007/payments/gen/quote/v1"
	railv1 "github.com/ndhaka007/payments/gen/rail/v1"
	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/health"
	"github.com/ndhaka007/payments/internal/idempotency"
	"github.com/ndhaka007/payments/internal/store"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

// New builds the gRPC server, registers all domain servers, health probes, and interceptor chain.
func New(
	ledgerSrv ledgerv1.LedgerServiceServer,
	paymentSrv paymentv1.PaymentServiceServer,
	quoteSrv quotev1.QuoteServiceServer,
	railSrv railv1.RailServiceServer,
	healthCore *health.Core,
	shardRouter *store.ShardRouter,
	jwtMgr *auth.JWTManager,
	requireAuth bool,
	rdb *redis.Client,
	rateLimitPerMin int,
	idemStore idempotency.Store,
	idemTTL time.Duration,
) *grpc.Server {
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			RecoveryInterceptor(),
			TraceInterceptor(),
			LoggingInterceptor(),
			JWTAuthInterceptor(jwtMgr, requireAuth),
			ShardInterceptor(shardRouter),
			RateLimitInterceptor(rdb, rateLimitPerMin),
			IdempotencyInterceptor(idemStore, idemTTL),
		),
	)

	ledgerv1.RegisterLedgerServiceServer(srv, ledgerSrv)
	paymentv1.RegisterPaymentServiceServer(srv, paymentSrv)
	if quoteSrv != nil {
		quotev1.RegisterQuoteServiceServer(srv, quoteSrv)
	}
	railv1.RegisterRailServiceServer(srv, railSrv)

	if healthCore != nil {
		healthCore.RegisterGRPC(srv)
	}
	reflection.Register(srv)
	return srv
}
