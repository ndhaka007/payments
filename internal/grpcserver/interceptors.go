package grpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"runtime/debug"
	"strings"
	"time"

	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/idempotency"
	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/payment"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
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

// LoggingInterceptor logs every gRPC call with method, latency, and status code using Zap.
func LoggingInterceptor() grpc.UnaryServerInterceptor {
	log := logger.Default().With(zap.String("component", "grpc"))
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		st, _ := status.FromError(err)

		log.Info("grpc request",
			zap.String("method", info.FullMethod),
			zap.String("code", st.Code().String()),
			zap.Int64("latency_ms", time.Since(start).Milliseconds()),
		)
		return resp, err
	}
}

// JWTAuthInterceptor verifies `authorization: Bearer <token>` metadata and injects verified Claims.
func JWTAuthInterceptor(jwtMgr *auth.JWTManager, requireAuth bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		// Always allow Kubernetes gRPC health probes unauthenticated.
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

var mutatingMethods = map[string]bool{
	"/payments.v1.PaymentsService/CreateAccount": true,
	"/payments.v1.PaymentsService/Deposit":       true,
	"/payments.v1.PaymentsService/CreatePayment": true,
}

// IdempotencyInterceptor enforces `idempotency-key` metadata on mutating gRPC methods.
func IdempotencyInterceptor(store idempotency.Store, ttl time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if store == nil || !mutatingMethods[info.FullMethod] {
			return handler(ctx, req)
		}

		md, _ := metadata.FromIncomingContext(ctx)
		keys := md.Get("idempotency-key")
		if len(keys) == 0 || strings.TrimSpace(keys[0]) == "" {
			return nil, status.Error(codes.InvalidArgument, "idempotency-key metadata is required")
		}
		key := keys[0]
		tenantID := auth.TenantIDFromContext(ctx)

		rawReq, _ := json.Marshal(req)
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
		if cached != nil {
			// Return cached error or unmarshaled replay
			return nil, status.Error(codes.AlreadyExists, "idempotent request already completed")
		}

		resp, err := handler(ctx, req)
		if err != nil {
			st, _ := status.FromError(err)
			if st.Code() == codes.Internal || st.Code() == codes.Unavailable {
				_ = store.Release(ctx, tenantID, info.FullMethod, key)
			}
			return nil, err
		}

		respBytes, _ := json.Marshal(resp)
		_ = store.Complete(ctx, tenantID, info.FullMethod, key, int(codes.OK), respBytes)
		return resp, nil
	}
}

// MapDomainError converts internal domain errors to canonical gRPC status codes.
func MapDomainError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, ledger.ErrInsufficientFunds):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ledger.ErrAccountNotFound), errors.Is(err, payment.ErrPaymentNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ledger.ErrUnbalancedEntry), errors.Is(err, ledger.ErrInvalidAmount), errors.Is(err, payment.ErrInvalidTransition):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, payment.ErrOptimisticLockFail):
		return status.Error(codes.Aborted, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
