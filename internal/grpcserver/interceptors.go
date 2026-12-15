package grpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"runtime/debug"
	"strings"
	"time"

	ledgerv1 "github.com/ndhaka007/payments/gen/ledger/v1"
	paymentv1 "github.com/ndhaka007/payments/gen/payment/v1"
	quotev1 "github.com/ndhaka007/payments/gen/quote/v1"
	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/health"
	"github.com/ndhaka007/payments/internal/idempotency"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// RecoveryInterceptor catches panics in RPC handlers so a single request never crashes the server.
func RecoveryInterceptor() grpc.UnaryServerInterceptor {
	log := logger.Default().With(zap.String("component", "grpc_recovery"))
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("panic recovered in gRPC handler",
					zap.String("method", info.FullMethod),
					zap.Any("panic", r),
					zap.ByteString("stack", debug.Stack()),
				)
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

// LoggingInterceptor logs every gRPC call with Zap and records Prometheus latency/count metrics.
func LoggingInterceptor() grpc.UnaryServerInterceptor {
	log := logger.Default().With(zap.String("component", "grpc"))
	metrics := health.DefaultMetrics()
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		elapsed := time.Since(start)
		st, _ := status.FromError(err)

		metrics.GRPCRequestsTotal.WithLabelValues(info.FullMethod, st.Code().String()).Inc()
		metrics.GRPCRequestDuration.WithLabelValues(info.FullMethod).Observe(elapsed.Seconds())

		log.Info("grpc request",
			zap.String("method", info.FullMethod),
			zap.String("code", st.Code().String()),
			zap.Int64("latency_ms", elapsed.Milliseconds()),
		)
		return resp, err
	}
}

// JWTAuthInterceptor verifies `authorization: Bearer <token>` metadata and injects verified Claims.
func JWTAuthInterceptor(jwtMgr *auth.JWTManager, requireAuth bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}

		md, _ := metadata.FromIncomingContext(ctx)
		authVals := md.Get("authorization")
		if len(authVals) == 0 {
			if !requireAuth {
				return handler(ctx, req)
			}
			return nil, status.Error(codes.Unauthenticated, "missing authorization bearer token")
		}

		tokenStr := strings.TrimSpace(strings.TrimPrefix(authVals[0], "Bearer "))
		claims, err := jwtMgr.Verify(tokenStr)
		if err != nil {
			return nil, status.Errorf(codes.Unauthenticated, "invalid token: %v", err)
		}
		return handler(auth.WithClaims(ctx, claims), req)
	}
}

// mutatingResponseFactories maps mutating gRPC full methods to fresh protobuf response instances
// so IdempotencyInterceptor can replay the exact original protobuf message transparently.
var mutatingResponseFactories = map[string]func() proto.Message{
	"/ledger.v1.LedgerService/CreateAccount":  func() proto.Message { return &ledgerv1.AccountResponse{} },
	"/ledger.v1.LedgerService/Deposit":        func() proto.Message { return &ledgerv1.JournalEntryResponse{} },
	"/payment.v1.PaymentService/CreatePayment": func() proto.Message { return &paymentv1.PaymentResponse{} },
	"/quote.v1.QuoteService/CreateQuote":      func() proto.Message { return &quotev1.QuoteResponse{} },
}

// RegisterIdempotentMethod allows additional domain services (e.g. QuoteService) to register replay factories.
func RegisterIdempotentMethod(fullMethod string, factory func() proto.Message) {
	mutatingResponseFactories[fullMethod] = factory
}

// IdempotencyInterceptor enforces `idempotency-key` metadata on mutating gRPC methods
// and replays the exact cached protobuf response on retry.
func IdempotencyInterceptor(store idempotency.Store, ttl time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		respFactory, isMutating := mutatingResponseFactories[info.FullMethod]
		if store == nil || !isMutating {
			return handler(ctx, req)
		}

		md, _ := metadata.FromIncomingContext(ctx)
		keys := md.Get("idempotency-key")
		if len(keys) == 0 || strings.TrimSpace(keys[0]) == "" {
			return nil, status.Error(codes.InvalidArgument, "idempotency-key metadata is required")
		}
		key := keys[0]
		tenantID := auth.TenantIDFromContext(ctx)

		var rawReq []byte
		if pm, ok := req.(proto.Message); ok {
			rawReq, _ = protojson.Marshal(pm)
		} else {
			rawReq, _ = json.Marshal(req)
		}
		reqHash := idempotency.HashPayload(rawReq)

		cached, err := store.Acquire(ctx, tenantID, info.FullMethod, key, reqHash, ttl)
		if err != nil {
			switch {
			case errors.Is(err, idempotency.ErrInProgress):
				return nil, status.Error(codes.Aborted, err.Error())
			case errors.Is(err, idempotency.ErrPayloadMismatch):
				return nil, status.Error(codes.InvalidArgument, err.Error())
			default:
				return nil, status.Errorf(codes.Internal, "idempotency error: %v", err)
			}
		}

		// Transparent protobuf replay on idempotency hit!
		if cached != nil {
			replayed := respFactory()
			if err := protojson.Unmarshal(cached.Body, replayed); err != nil {
				return nil, status.Errorf(codes.Internal, "failed to replay cached response: %v", err)
			}
			return replayed, nil
		}

		resp, err := handler(ctx, req)
		if err != nil {
			st, _ := status.FromError(err)
			if st.Code() == codes.Internal || st.Code() == codes.Unavailable {
				_ = store.Release(ctx, tenantID, info.FullMethod, key)
			}
			return nil, err
		}

		var respBytes []byte
		if pm, ok := resp.(proto.Message); ok {
			respBytes, _ = protojson.Marshal(pm)
		} else {
			respBytes, _ = json.Marshal(resp)
		}
		_ = store.Complete(ctx, tenantID, info.FullMethod, key, int(codes.OK), respBytes)
		return resp, nil
	}
}
