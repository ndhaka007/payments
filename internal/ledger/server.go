package ledger

import (
	"context"
	"errors"
	"fmt"

	ledgerv1 "github.com/ndhaka007/payments/gen/ledger/v1"
	"github.com/ndhaka007/payments/internal/auth"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/money"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Server implements ledgerv1.LedgerServiceServer directly inside the ledger domain package.
type Server struct {
	ledgerv1.UnimplementedLedgerServiceServer
	core *Core
}

func NewServer(core *Core) *Server {
	return &Server{core: core}
}

func (s *Server) CreateAccount(ctx context.Context, req *ledgerv1.CreateAccountRequest) (*ledgerv1.AccountResponse, error) {
	acc, err := s.core.Accounts.Create(ctx, account.CreateInput{
		TenantID:       auth.TenantIDFromContext(ctx),
		Code:           req.GetCode(),
		AssetCode:      req.GetAssetCode(),
		AccountType:    account.Type(req.GetAccountType()),
		AllowOverdraft: req.GetAllowOverdraft(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &ledgerv1.AccountResponse{
		Id:            acc.ID,
		TenantId:      acc.TenantID,
		Code:          acc.Code,
		AssetCode:     acc.AssetCode,
		AccountType:   string(acc.AccountType),
		NormalBalance: string(acc.NormalBalance),
		Status:        acc.Status,
	}, nil
}

func (s *Server) Deposit(ctx context.Context, req *ledgerv1.DepositRequest) (*ledgerv1.JournalEntryResponse, error) {
	if req.GetMoney() == nil {
		return nil, status.Error(codes.InvalidArgument, "money is required")
	}
	amt, err := money.Parse(req.GetMoney().GetAmount(), req.GetMoney().GetAsset())
	if err != nil || !amt.IsPositive() {
		return nil, status.Error(codes.InvalidArgument, "money.amount must be a positive integer string in minor units")
	}

	tenantID := auth.TenantIDFromContext(ctx)
	fundingAcc, err := s.core.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
		TenantID:       tenantID,
		Code:           fmt.Sprintf("rail:funding:clearing:%s", amt.Asset),
		AssetCode:      amt.Asset,
		AccountType:    account.TypeAsset,
		AllowOverdraft: true,
	})
	if err != nil {
		return nil, mapError(err)
	}

	idemKey := idempotencyKeyFromMD(ctx)
	if idemKey == "" {
		idemKey = id.New("dp_")
	}

	posted, err := s.core.Post(ctx, PostRequest{
		TenantID:       tenantID,
		IdempotencyKey: "deposit:" + idemKey,
		ReferenceType:  "DEPOSIT",
		ReferenceID:    req.GetAccountId(),
		Description:    fmt.Sprintf("Deposit %s %s to %s", amt.String(), amt.Asset, req.GetAccountId()),
		Postings: []posting.Request{
			{AccountID: fundingAcc.ID, AssetCode: amt.Asset, Direction: account.DirectionDebit, Amount: amt.Value},
			{AccountID: req.GetAccountId(), AssetCode: amt.Asset, Direction: account.DirectionCredit, Amount: amt.Value},
		},
	})
	if err != nil {
		return nil, mapError(err)
	}

	return &ledgerv1.JournalEntryResponse{
		Id:            posted.Entry.ID,
		ReferenceType: posted.Entry.ReferenceType,
		ReferenceId:   posted.Entry.ReferenceID,
		Description:   posted.Entry.Description,
		PostingsCount: int32(len(posted.Postings)),
	}, nil
}

func (s *Server) GetBalance(ctx context.Context, req *ledgerv1.GetBalanceRequest) (*ledgerv1.BalanceResponse, error) {
	bal, err := s.core.Accounts.GetBalance(ctx, req.GetAccountId())
	if err != nil {
		return nil, mapError(err)
	}
	return &ledgerv1.BalanceResponse{
		AccountId:     bal.AccountID,
		AssetCode:     bal.AssetCode,
		PostedBalance: bal.PostedBalance.String(),
		Version:       bal.Version,
	}, nil
}

func mapError(err error) error {
	switch {
	case errors.Is(err, account.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, account.ErrInsufficientFunds):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, posting.ErrUnbalancedEntry), errors.Is(err, posting.ErrInvalidAmount):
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
