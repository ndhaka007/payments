package ledger

import (
	"context"
	"fmt"
	"math/big"
	"sort"

	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

//go:generate mockgen -source=service.go -destination=mocks/mock_repository.go -package=mocks

// Repository abstracts ledger persistence (PostgreSQL/GORM in prod, mockgen/in-memory in unit tests).
type Repository interface {
	CreateAccount(ctx context.Context, acc Account) error
	GetAccount(ctx context.Context, accountID string) (Account, error)
	GetAccountByCode(ctx context.Context, tenantID, code string) (Account, error)
	GetBalance(ctx context.Context, accountID string) (Balance, error)

	// LockAccountsAndBalances locks rows in ascending lexicographical accountID order
	// (SELECT ... FOR UPDATE) to guarantee deadlock-free concurrent postings.
	LockAccountsAndBalances(ctx context.Context, sortedAccountIDs []string) (map[string]Account, map[string]Balance, error)

	FindJournalByIdempotencyKey(ctx context.Context, tenantID, key string) (*JournalEntry, error)
	GetJournalEntry(ctx context.Context, entryID string) (*JournalEntry, error)
	InsertJournalEntry(ctx context.Context, entry JournalEntry) error
	UpdateAccountBalance(ctx context.Context, accountID string, newPosted *big.Int) error
}

// Service implements strict double-entry bookkeeping business rules.
type Service struct {
	repo Repository
	tx   store.TxManager
	log  *zap.Logger
}

func NewService(repo Repository, tx store.TxManager) *Service {
	return &Service{
		repo: repo,
		tx:   tx,
		log:  logger.Default().With(zap.String("component", "ledger")),
	}
}

// CreateAccount creates a new account in the Chart of Accounts with an initial 0 balance.
func (s *Service) CreateAccount(ctx context.Context, tenantID, code, assetCode string, accType AccountType, allowOverdraft bool) (Account, error) {
	acc := Account{
		ID:             id.NewAccount(),
		TenantID:       tenantID,
		Code:           code,
		AssetCode:      assetCode,
		AccountType:    accType,
		NormalBalance:  NormalBalanceFor(accType),
		AllowOverdraft: allowOverdraft,
		Status:         "ACTIVE",
	}

	err := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		return s.repo.CreateAccount(txCtx, acc)
	})
	if err != nil {
		return Account{}, fmt.Errorf("ledger.CreateAccount: %w", err)
	}

	s.log.Info("ledger account created",
		zap.String("account_id", acc.ID),
		zap.String("tenant_id", acc.TenantID),
		zap.String("code", acc.Code),
		zap.String("asset", acc.AssetCode),
		zap.String("type", string(acc.AccountType)),
	)
	return acc, nil
}

// GetBalance retrieves the O(1) materialized balance for an account.
func (s *Service) GetBalance(ctx context.Context, accountID string) (Balance, error) {
	return s.repo.GetBalance(ctx, accountID)
}

// GetOrCreateSystemAccount fetches a named system account (e.g. rail:bank_mock:clearing:USD)
// or creates it atomically if it does not yet exist.
func (s *Service) GetOrCreateSystemAccount(ctx context.Context, tenantID, code, assetCode string, accType AccountType, allowOverdraft bool) (Account, error) {
	existing, err := s.repo.GetAccountByCode(ctx, tenantID, code)
	if err == nil {
		return existing, nil
	}
	return s.CreateAccount(ctx, tenantID, code, assetCode, accType, allowOverdraft)
}

// ValidateBalanced enforces the fundamental double-entry invariant:
// for every asset involved, SUM(DEBIT) == SUM(CREDIT).
func ValidateBalanced(postings []PostingRequest) error {
	if len(postings) < 2 {
		return ErrEmptyPostings
	}

	totals := make(map[string]*big.Int)
	for _, p := range postings {
		if p.Amount == nil || p.Amount.Sign() <= 0 {
			return fmt.Errorf("%w: account=%s", ErrInvalidAmount, p.AccountID)
		}
		if _, ok := totals[p.AssetCode]; !ok {
			totals[p.AssetCode] = big.NewInt(0)
		}
		switch p.Direction {
		case DirectionDebit:
			totals[p.AssetCode].Add(totals[p.AssetCode], p.Amount)
		case DirectionCredit:
			totals[p.AssetCode].Sub(totals[p.AssetCode], p.Amount)
		default:
			return fmt.Errorf("ledger: invalid direction %q", p.Direction)
		}
	}

	for asset, net := range totals {
		if net.Sign() != 0 {
			return fmt.Errorf("%w: asset=%s net_imbalance=%s", ErrUnbalancedEntry, asset, net.String())
		}
	}
	return nil
}

// PostJournalEntry atomically validates, locks accounts in deterministic order,
// checks overdraft rules, writes immutable journal_entries + postings, and updates balances.
func (s *Service) PostJournalEntry(ctx context.Context, req PostJournalRequest) (JournalEntry, error) {
	// 1. Validate zero-sum invariant before touching the database.
	if err := ValidateBalanced(req.Postings); err != nil {
		return JournalEntry{}, err
	}

	var result JournalEntry
	err := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		// 2. Idempotency check inside the transaction.
		if req.IdempotencyKey != "" {
			existing, err := s.repo.FindJournalByIdempotencyKey(txCtx, req.TenantID, req.IdempotencyKey)
			if err != nil {
				return err
			}
			if existing != nil {
				s.log.Info("journal entry idempotency hit; returning existing entry",
					zap.String("journal_entry_id", existing.ID),
					zap.String("idempotency_key", req.IdempotencyKey),
				)
				result = *existing
				return nil
			}
		}

		// 3. Collect unique account IDs and sort lexicographically to prevent deadlocks.
		idSet := make(map[string]struct{}, len(req.Postings))
		for _, p := range req.Postings {
			idSet[p.AccountID] = struct{}{}
		}
		sortedIDs := make([]string, 0, len(idSet))
		for aid := range idSet {
			sortedIDs = append(sortedIDs, aid)
		}
		sort.Strings(sortedIDs)

		// 4. Lock all accounts + balance rows in ascending ID order.
		accounts, balances, err := s.repo.LockAccountsAndBalances(txCtx, sortedIDs)
		if err != nil {
			return err
		}

		// 5. Compute net balance deltas per account and enforce account status, asset match & overdraft rules.
		deltas := make(map[string]*big.Int, len(sortedIDs))
		for _, p := range req.Postings {
			acc, ok := accounts[p.AccountID]
			if !ok {
				return fmt.Errorf("%w: %s", ErrAccountNotFound, p.AccountID)
			}
			if acc.Status != "ACTIVE" {
				return fmt.Errorf("%w: %s (%s)", ErrAccountInactive, acc.ID, acc.Status)
			}
			if acc.AssetCode != p.AssetCode {
				return fmt.Errorf("%w: account=%s has %s, posting has %s", ErrAccountAssetMismatch, acc.ID, acc.AssetCode, p.AssetCode)
			}

			if _, ok := deltas[acc.ID]; !ok {
				deltas[acc.ID] = big.NewInt(0)
			}
			// If posting direction matches normal_balance, it INCREASES balance; otherwise DECREASES.
			if p.Direction == acc.NormalBalance {
				deltas[acc.ID].Add(deltas[acc.ID], p.Amount)
			} else {
				deltas[acc.ID].Sub(deltas[acc.ID], p.Amount)
			}
		}

		newBalances := make(map[string]*big.Int, len(sortedIDs))
		for _, aid := range sortedIDs {
			acc := accounts[aid]
			bal := balances[aid]
			updated := new(big.Int).Add(bal.PostedBalance, deltas[aid])
			if !acc.AllowOverdraft && updated.Sign() < 0 {
				return fmt.Errorf("%w: account=%s (%s) balance=%s delta=%s",
					ErrInsufficientFunds, acc.ID, acc.Code, bal.PostedBalance.String(), deltas[aid].String())
			}
			newBalances[aid] = updated
		}

		// 6. Build immutable journal entry + postings with VARCHAR(14) IDs.
		entryID := id.NewJournal()
		postings := make([]Posting, 0, len(req.Postings))
		for _, p := range req.Postings {
			postings = append(postings, Posting{
				ID:             id.NewPosting(),
				JournalEntryID: entryID,
				AccountID:      p.AccountID,
				AssetCode:      p.AssetCode,
				Direction:      p.Direction,
				Amount:         new(big.Int).Set(p.Amount),
			})
		}

		entry := JournalEntry{
			ID:              entryID,
			TenantID:        req.TenantID,
			PaymentID:       req.PaymentID,
			PaymentLegID:    req.PaymentLegID,
			IdempotencyKey:  req.IdempotencyKey,
			ReferenceType:   req.ReferenceType,
			ReferenceID:     req.ReferenceID,
			ReversesEntryID: req.ReversesEntryID,
			Description:     req.Description,
			Metadata:        req.Metadata,
			Postings:        postings,
		}

		if err := s.repo.InsertJournalEntry(txCtx, entry); err != nil {
			return err
		}

		// 7. Update materialized account balances.
		for _, aid := range sortedIDs {
			if err := s.repo.UpdateAccountBalance(txCtx, aid, newBalances[aid]); err != nil {
				return err
			}
		}

		result = entry
		return nil
	})
	if err != nil {
		s.log.Warn("failed to post journal entry",
			zap.String("reference_type", req.ReferenceType),
			zap.String("reference_id", req.ReferenceID),
			zap.Error(err),
		)
		return JournalEntry{}, err
	}

	s.log.Info("journal entry posted",
		zap.String("journal_entry_id", result.ID),
		zap.String("reference_type", result.ReferenceType),
		zap.String("reference_id", result.ReferenceID),
		zap.Int("postings_count", len(result.Postings)),
	)
	return result, nil
}

// ReverseJournalEntry creates a new immutable offsetting journal entry that flips
// every DEBIT to CREDIT and every CREDIT to DEBIT. Original entries are NEVER modified.
func (s *Service) ReverseJournalEntry(ctx context.Context, tenantID, originalEntryID, idempotencyKey, reason string) (JournalEntry, error) {
	orig, err := s.repo.GetJournalEntry(ctx, originalEntryID)
	if err != nil {
		return JournalEntry{}, err
	}
	if orig == nil {
		return JournalEntry{}, fmt.Errorf("ledger: original journal entry %s not found", originalEntryID)
	}

	reversedPostings := make([]PostingRequest, 0, len(orig.Postings))
	for _, p := range orig.Postings {
		dir := DirectionCredit
		if p.Direction == DirectionCredit {
			dir = DirectionDebit
		}
		reversedPostings = append(reversedPostings, PostingRequest{
			AccountID: p.AccountID,
			AssetCode: p.AssetCode,
			Direction: dir,
			Amount:    new(big.Int).Set(p.Amount),
		})
	}

	return s.PostJournalEntry(ctx, PostJournalRequest{
		TenantID:        tenantID,
		PaymentID:       orig.PaymentID,
		PaymentLegID:    orig.PaymentLegID,
		IdempotencyKey:  idempotencyKey,
		ReferenceType:   "REVERSAL",
		ReferenceID:     orig.ReferenceID,
		ReversesEntryID: &orig.ID,
		Description:     fmt.Sprintf("Reversal of %s: %s", orig.ID, reason),
		Postings:        reversedPostings,
	})
}
