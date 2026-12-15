package ledger

import (
	"context"
	"fmt"
	"math/big"
	"sort"

	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/journal"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/ndhaka007/payments/pkg/types"
	"go.uber.org/zap"
)

// PostRequest describes an atomic, balanced double-entry accounting event.
type PostRequest struct {
	TenantID        string
	PaymentID       *string
	PaymentLegID    *string
	IdempotencyKey  string
	ReferenceType   string
	ReferenceID     string
	ReversesEntryID *string
	Description     string
	Metadata        map[string]any
	Postings        []posting.Request
}

// PostedEntry is the combined immutable journal header + its balanced postings.
type PostedEntry struct {
	Entry    journal.Entity
	Postings []posting.Entity
}

// Core coordinates Account, Journal, and Posting repositories atomically inside WithinTx.
// Each repo owns strictly its own table; Core guarantees all-or-nothing double-entry commits.
type Core struct {
	Accounts    *account.Core
	accountRepo account.Repository
	journalRepo journal.Repository
	postingRepo posting.Repository
	tx          store.TxManager
	log         *zap.Logger
}

func NewCore(
	accRepo account.Repository,
	jRepo journal.Repository,
	pRepo posting.Repository,
	tx store.TxManager,
) *Core {
	return &Core{
		Accounts:    account.NewCore(accRepo, tx),
		accountRepo: accRepo,
		journalRepo: jRepo,
		postingRepo: pRepo,
		tx:          tx,
		log:         logger.Default().With(zap.String("component", "ledger_core")),
	}
}

// Post atomically validates zero-sum, locks accounts in ascending ID order, checks overdrafts,
// inserts journal_entry + postings, and updates account_balances in ONE transaction.
func (c *Core) Post(ctx context.Context, req PostRequest) (PostedEntry, error) {
	if err := posting.ValidateBalanced(req.Postings); err != nil {
		return PostedEntry{}, err
	}

	var result PostedEntry
	err := c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		// 1. Idempotency check inside the transaction.
		if req.IdempotencyKey != "" {
			existing, err := c.journalRepo.FindByIdempotencyKey(txCtx, req.TenantID, req.IdempotencyKey)
			if err != nil {
				return err
			}
			if existing != nil {
				lines, err := c.postingRepo.ListByJournalID(txCtx, existing.ID)
				if err != nil {
					return err
				}
				c.log.Info("journal idempotency hit; returning existing entry",
					zap.String("journal_entry_id", existing.ID),
					zap.String("idempotency_key", req.IdempotencyKey),
				)
				result = PostedEntry{Entry: *existing, Postings: lines}
				return nil
			}
		}

		// 2. Collect unique account IDs and sort lexicographically to guarantee deadlock-free locking.
		idSet := make(map[string]struct{}, len(req.Postings))
		for _, p := range req.Postings {
			idSet[p.AccountID] = struct{}{}
		}
		sortedIDs := make([]string, 0, len(idSet))
		for aid := range idSet {
			sortedIDs = append(sortedIDs, aid)
		}
		sort.Strings(sortedIDs)

		// 3. Lock accounts & balances via account.Repository.
		accounts, balances, err := c.accountRepo.LockForUpdate(txCtx, sortedIDs)
		if err != nil {
			return err
		}

		// 4. Compute net balance deltas and enforce status, asset match, and overdraft rules.
		deltas := make(map[string]*big.Int, len(sortedIDs))
		for _, p := range req.Postings {
			acc, ok := accounts[p.AccountID]
			if !ok {
				return fmt.Errorf("%w: %s", account.ErrNotFound, p.AccountID)
			}
			if acc.Status != "ACTIVE" {
				return fmt.Errorf("%w: %s (%s)", account.ErrInactive, acc.ID, acc.Status)
			}
			if acc.AssetCode != p.AssetCode {
				return fmt.Errorf("%w: account=%s has %s, posting has %s", account.ErrAssetMismatch, acc.ID, acc.AssetCode, p.AssetCode)
			}
			if _, ok := deltas[acc.ID]; !ok {
				deltas[acc.ID] = big.NewInt(0)
			}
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
			updated := new(big.Int).Add(bal.PostedBalance.Int, deltas[aid])
			if !acc.AllowOverdraft && updated.Sign() < 0 {
				return fmt.Errorf("%w: account=%s (%s) balance=%s delta=%s",
					account.ErrInsufficientFunds, acc.ID, acc.Code, bal.PostedBalance.String(), deltas[aid].String())
			}
			newBalances[aid] = updated
		}

		// 5. Write journal_entries row via journal.Repository.
		entryID := id.NewJournal()
		entry := journal.Entity{
			ID:              entryID,
			TenantID:        req.TenantID,
			PaymentID:       req.PaymentID,
			PaymentLegID:    req.PaymentLegID,
			IdempotencyKey:  req.IdempotencyKey,
			ReferenceType:   req.ReferenceType,
			ReferenceID:     req.ReferenceID,
			ReversesEntryID: req.ReversesEntryID,
			Description:     req.Description,
			Metadata:        types.JSONMap(req.Metadata),
		}
		if err := entry.Validate(); err != nil {
			return err
		}
		if err := c.journalRepo.Create(txCtx, entry); err != nil {
			return err
		}

		// 6. Write postings rows via posting.Repository.
		lines := make([]posting.Entity, 0, len(req.Postings))
		for _, p := range req.Postings {
			lines = append(lines, posting.Entity{
				ID:             id.NewPosting(),
				JournalEntryID: entryID,
				AccountID:      p.AccountID,
				AssetCode:      p.AssetCode,
				Direction:      p.Direction,
				Amount:         types.FromBigInt(p.Amount),
			})
		}
		if err := c.postingRepo.CreateBatch(txCtx, lines); err != nil {
			return err
		}

		// 7. Update materialized account_balances via account.Repository.
		for _, aid := range sortedIDs {
			if err := c.accountRepo.UpdateBalance(txCtx, aid, newBalances[aid]); err != nil {
				return err
			}
		}

		result = PostedEntry{Entry: entry, Postings: lines}
		return nil
	})
	if err != nil {
		c.log.Warn("failed to post journal entry",
			zap.String("reference_type", req.ReferenceType),
			zap.String("reference_id", req.ReferenceID),
			zap.Error(err),
		)
		return PostedEntry{}, err
	}

	c.log.Info("journal entry posted",
		zap.String("journal_entry_id", result.Entry.ID),
		zap.String("reference_type", result.Entry.ReferenceType),
		zap.String("reference_id", result.Entry.ReferenceID),
		zap.Int("postings_count", len(result.Postings)),
	)
	return result, nil
}

// Reverse creates a brand-new immutable offsetting entry flipping DEBIT <-> CREDIT.
func (c *Core) Reverse(ctx context.Context, tenantID, originalEntryID, idempotencyKey, reason string) (PostedEntry, error) {
	orig, err := c.journalRepo.GetByID(ctx, originalEntryID)
	if err != nil {
		return PostedEntry{}, err
	}
	if orig == nil {
		return PostedEntry{}, fmt.Errorf("%w: %s", journal.ErrNotFound, originalEntryID)
	}
	origPostings, err := c.postingRepo.ListByJournalID(ctx, orig.ID)
	if err != nil {
		return PostedEntry{}, err
	}

	reversed := make([]posting.Request, 0, len(origPostings))
	for _, p := range origPostings {
		dir := account.DirectionCredit
		if p.Direction == account.DirectionCredit {
			dir = account.DirectionDebit
		}
		reversed = append(reversed, posting.Request{
			AccountID: p.AccountID,
			AssetCode: p.AssetCode,
			Direction: dir,
			Amount:    new(big.Int).Set(p.Amount.Int),
		})
	}

	return c.Post(ctx, PostRequest{
		TenantID:        tenantID,
		PaymentID:       orig.PaymentID,
		PaymentLegID:    orig.PaymentLegID,
		IdempotencyKey:  idempotencyKey,
		ReferenceType:   "REVERSAL",
		ReferenceID:     orig.ReferenceID,
		ReversesEntryID: &orig.ID,
		Description:     fmt.Sprintf("Reversal of %s: %s", orig.ID, reason),
		Postings:        reversed,
	})
}

// FindJournalByPaymentAndType locates the latest journal entry for a payment and reference type (e.g. "SETTLEMENT").
func (c *Core) FindJournalByPaymentAndType(ctx context.Context, paymentID, referenceType string) (*journal.Entity, error) {
	return c.journalRepo.FindByPaymentAndType(ctx, paymentID, referenceType)
}
