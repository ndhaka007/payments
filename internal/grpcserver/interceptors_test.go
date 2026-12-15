package grpcserver_test

import (
	"context"
	"sync"
	"testing"
	"time"

	ledgerv1 "github.com/ndhaka007/payments/gen/ledger/v1"
	"github.com/ndhaka007/payments/internal/grpcserver"
	"github.com/ndhaka007/payments/internal/idempotency"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type memIdemStore struct {
	mu   sync.Mutex
	rows map[string]struct {
		hash   string
		status string
		resp   *idempotency.CachedResponse
	}
}

func newMemIdemStore() *memIdemStore {
	return &memIdemStore{rows: make(map[string]struct {
		hash   string
		status string
		resp   *idempotency.CachedResponse
	})}
}

func (m *memIdemStore) Acquire(_ context.Context, tenant, ep, key, hash string, _ time.Duration) (*idempotency.CachedResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := tenant + "|" + ep + "|" + key
	if r, ok := m.rows[k]; ok {
		if r.hash != hash {
			return nil, idempotency.ErrPayloadMismatch
		}
		if r.status == "COMPLETED" {
			return r.resp, nil
		}
		return nil, idempotency.ErrInProgress
	}
	m.rows[k] = struct {
		hash   string
		status string
		resp   *idempotency.CachedResponse
	}{hash: hash, status: "IN_PROGRESS"}
	return nil, nil
}

func (m *memIdemStore) Complete(_ context.Context, tenant, ep, key string, code int, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := tenant + "|" + ep + "|" + key
	r := m.rows[k]
	r.status = "COMPLETED"
	r.resp = &idempotency.CachedResponse{StatusCode: code, Body: append([]byte(nil), body...)}
	m.rows[k] = r
	return nil
}

func (m *memIdemStore) Release(_ context.Context, tenant, ep, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.rows, tenant+"|"+ep+"|"+key)
	return nil
}

func TestGRPCIdempotencyTransparentProtobufReplay(t *testing.T) {
	store := newMemIdemStore()
	interceptor := grpcserver.IdempotencyInterceptor(store, time.Hour)
	info := &grpc.UnaryServerInfo{FullMethod: "/ledger.v1.LedgerService/CreateAccount"}

	calls := 0
	handler := func(_ context.Context, _ any) (any, error) {
		calls++
		return &ledgerv1.AccountResponse{
			Id:        "ac_1234567890a",
			Code:      "user:u1:USD",
			AssetCode: "USD",
		}, nil
	}

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("idempotency-key", "idem-1"))
	req := &ledgerv1.CreateAccountRequest{Code: "user:u1:USD", AssetCode: "USD"}

	// 1st call executes handler
	resp1, err := interceptor(ctx, req, info, handler)
	if err != nil {
		t.Fatalf("first call failed: %v", err)
	}
	acc1 := resp1.(*ledgerv1.AccountResponse)

	// 2nd call with same key & payload transparently replays exact protobuf without calling handler!
	resp2, err := interceptor(ctx, req, info, handler)
	if err != nil {
		t.Fatalf("replay call failed: %v", err)
	}
	acc2 := resp2.(*ledgerv1.AccountResponse)

	if calls != 1 {
		t.Fatalf("expected handler called once, got %d", calls)
	}
	if acc2.GetId() != acc1.GetId() || acc2.GetCode() != acc1.GetCode() {
		t.Fatalf("replayed protobuf mismatch: got %+v, want %+v", acc2, acc1)
	}

	// 3rd call with same key but DIFFERENT payload returns InvalidArgument
	diffReq := &ledgerv1.CreateAccountRequest{Code: "user:u2:EUR", AssetCode: "EUR"}
	_, err = interceptor(ctx, diffReq, info, handler)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument on payload mismatch, got %v", err)
	}
}
