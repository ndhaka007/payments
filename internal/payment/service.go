package payment

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/outbox"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
)

// Orchestrator coordinates the full Payment Saga:
//   Step 1: Create Payment + Reserve Funds (Ledger Entry #1: user:available -> user:pending) + Outbox.
//   Step 2: Smart Router selects ranked healthy rails (Bank / Stablecoin).
//   Step 3: Execute Payout with Safe Failover (auto-failover ONLY on definitive pre-exec errors).
//   Step 4: Settle (Ledger Entry #2: user:pending -> rail:settlement; + FX bridge if cross-border)
//           OR Compensate (Ledger Entry Release: user:pending -> user:available).
type Orchestrator struct {
	repo   Repository
	ledger *ledger.Service
	router *rail.SmartRouter
	outbox outbox.Writer
	tx     store.TxManager
	log    *zap.Logger
}

func NewOrchestrator(
	repo Repository,
	ledgerSvc *ledger.Service,
	router *rail.SmartRouter,
	outboxWriter outbox.Writer,
	tx store.TxManager,
) *Orchestrator {
	return &Orchestrator{
		repo:   repo,
		ledger: ledgerSvc,
		router: router,
		outbox: outboxWriter,
		tx:     tx,
		log:    logger.Default().With(zap.String("component", "payment_orchestrator")),
	}
}

// ExecutePayment runs the end-to-end payment saga and returns the final Payment state with all Legs.
func (o *Orchestrator) ExecutePayment(ctx context.Context, req CreatePaymentRequest) (Payment, error) {
	if req.SourceAmount == nil || req.SourceAmount.Sign() <= 0 {
		return Payment{}, fmt.Errorf("payment: source_amount must be > 0")
	}
	if req.DestAsset == "" {
		req.DestAsset = req.SourceAsset
	}
	if req.DestAmount == nil || req.DestAmount.Sign() <= 0 {
		req.DestAmount = new(big.Int).Set(req.SourceAmount)
	}

	// 1. Ask Smart Router for ranked healthy candidate rails BEFORE locking funds.
	candidates, err := o.router.Route(ctx, rail.RouteRequest{
		Asset:           req.DestAsset,
		PreferredRailID: req.PreferredRailID,
		RequirePayout:   true,
	})
	if err != nil {
		return Payment{}, fmt.Errorf("payment.ExecutePayment routing: %w", err)
	}

	// Validate destination against the primary rail upfront.
	primaryAdapter := candidates[0].Adapter
	if err := primaryAdapter.ValidateDestination(ctx, req.Destination); err != nil {
		return Payment{}, err
	}

	// Ensure user's pending hold account exists for two-phase reservation.
	pendingAcc, err := o.ledger.GetOrCreateSystemAccount(
		ctx, req.TenantID,
		fmt.Sprintf("hold:%s:pending:%s", req.SourceAccountID, req.SourceAsset),
		req.SourceAsset, ledger.AccountTypeLiability, false,
	)
	if err != nil {
		return Payment{}, fmt.Errorf("payment: init pending account: %w", err)
	}

	// 2. STEP 1 (Atomic DB Tx): Create Payment (CREATED -> FUNDS_RESERVED) + Journal Entry #1 + Outbox.
	p := Payment{
		ID:              id.NewPayment(),
		TenantID:        req.TenantID,
		IdempotencyKey:  req.IdempotencyKey,
		SourceAccountID: req.SourceAccountID,
		SourceAsset:     req.SourceAsset,
		SourceAmount:    new(big.Int).Set(req.SourceAmount),
		DestAsset:       req.DestAsset,
		DestAmount:      new(big.Int).Set(req.DestAmount),
		DestRailID:      primaryAdapter.Capabilities().RailID,
		DestDetails:     req.Destination,
		QuoteID:         req.QuoteID,
		Status:          StatusCreated,
		Metadata:        req.Metadata,
	}

	err = o.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if err := o.repo.CreatePayment(txCtx, p); err != nil {
			return err
		}

		// Journal Entry #1: Reserve funds (DEBIT user:available, CREDIT user:pending).
		// Note: Both are LIABILITY (normal_balance=CREDIT), so DEBIT reduces available and CREDIT increases pending!
		_, err := o.ledger.PostJournalEntry(txCtx, ledger.PostJournalRequest{
			TenantID:       req.TenantID,
			PaymentID:      &p.ID,
			IdempotencyKey: fmt.Sprintf("reserve:%s", p.ID),
			ReferenceType:  "RESERVE",
			ReferenceID:    p.ID,
			Description:    fmt.Sprintf("Reserve %s %s for payment %s", p.SourceAmount.String(), p.SourceAsset, p.ID),
			Postings: []ledger.PostingRequest{
				{AccountID: p.SourceAccountID, AssetCode: p.SourceAsset, Direction: ledger.DirectionDebit, Amount: p.SourceAmount},
				{AccountID: pendingAcc.ID, AssetCode: p.SourceAsset, Direction: ledger.DirectionCredit, Amount: p.SourceAmount},
			},
		})
		if err != nil {
			return err
		}

		p.Version, err = o.repo.UpdatePaymentStatus(txCtx, p.ID, StatusCreated, StatusFundsReserved, p.Version, p.DestRailID, "funds reserved in ledger")
		if err != nil {
			return err
		}
		p.Status = StatusFundsReserved

		if o.outbox != nil {
			return o.outbox.Enqueue(txCtx, "PAYMENT", p.ID, "payment.funds_reserved", map[string]any{
				"payment_id": p.ID,
				"tenant_id":  p.TenantID,
				"status":     p.Status,
				"amount":     p.SourceAmount.String(),
				"asset":      p.SourceAsset,
			})
		}
		return nil
	})
	if err != nil {
		o.log.Warn("payment reserve failed", zap.String("payment_id", p.ID), zap.Error(err))
		return Payment{}, err
	}

	o.log.Info("payment funds reserved; dispatching to smart router candidates",
		zap.String("payment_id", p.ID),
		zap.String("source_asset", p.SourceAsset),
		zap.String("dest_asset", p.DestAsset),
		zap.Int("candidates", len(candidates)),
	)

	// 3. STEP 2: Dispatch to candidate rails with Safe Failover!
	//    Notice: External network calls happen OUTSIDE the database transaction.
	var lastErr error
	for idx, cand := range candidates {
		adapter := cand.Adapter
		railID := adapter.Capabilities().RailID
		leg := Leg{
			ID:          id.NewLeg(),
			PaymentID:   p.ID,
			LegIndex:    idx + 1,
			LegType:     "PAYOUT",
			RailID:      railID,
			ExternalRef: fmt.Sprintf("%s_L%d", p.ID, idx+1), // Deterministic rail-side idempotency ref
			AssetCode:   p.DestAsset,
			Amount:      new(big.Int).Set(p.DestAmount),
			Status:      "PENDING",
		}
		if err := o.repo.CreateLeg(ctx, leg); err != nil {
			return p, err
		}

		start := time.Now()
		res, railErr := adapter.InitiatePayout(ctx, rail.PayoutRequest{
			PaymentID:   p.ID,
			LegID:       leg.ID,
			ExternalRef: leg.ExternalRef,
			Asset:       p.DestAsset,
			Amount:      p.DestAmount,
			Destination: p.DestDetails,
		})
		latency := time.Since(start)

		if railErr != nil {
			lastErr = railErr
			var rErr *rail.RailError
			if errors.As(railErr, &rErr) {
				o.router.RecordOutcome(ctx, railID, false, latency)

				switch rErr.Class {
				case rail.FailurePreExec:
					// SAFE FAILOVER: Rail never executed the payout -> mark leg FAILED and try next candidate!
					_ = o.repo.UpdateLeg(ctx, leg.ID, "FAILED", "", rErr.Code)
					o.log.Warn("rail pre-exec outage; failing over to next healthy rail",
						zap.String("payment_id", p.ID), zap.String("failed_rail", railID), zap.String("code", rErr.Code))
					continue

				case rail.FailureAmbiguous:
					// NEVER DOUBLE-PAY: Escalate to MANUAL_REVIEW so poller can verify GetTransferStatus.
					_ = o.repo.UpdateLeg(ctx, leg.ID, "STATUS_UNKNOWN", "", rErr.Code)
					_ = o.transitionManualReview(ctx, &p, railID, rErr.Error())
					return o.repo.GetPayment(ctx, p.ID)

				case rail.FailureBusiness:
					// Definitive business rejection -> stop failover and compensate immediately.
					_ = o.repo.UpdateLeg(ctx, leg.ID, "FAILED", "", rErr.Code)
					_ = o.compensate(ctx, &p, pendingAcc.ID, rErr.Error())
					return o.repo.GetPayment(ctx, p.ID)
				}
			}

			// Unknown error -> treat as ambiguous to avoid double-payout.
			o.router.RecordOutcome(ctx, railID, false, latency)
			_ = o.repo.UpdateLeg(ctx, leg.ID, "STATUS_UNKNOWN", "", "UNKNOWN_ERROR")
			_ = o.transitionManualReview(ctx, &p, railID, railErr.Error())
			return o.repo.GetPayment(ctx, p.ID)
		}

		// Rail accepted/settled the payout!
		o.router.RecordOutcome(ctx, railID, true, latency)
		if err := o.settlePayment(ctx, &p, leg, res, pendingAcc.ID); err != nil {
			return p, err
		}
		return o.repo.GetPayment(ctx, p.ID)
	}

	// All candidate rails failed with pre-exec errors -> run Compensation Saga (release reserved funds).
	reason := "all eligible rails unavailable"
	if lastErr != nil {
		reason = lastErr.Error()
	}
	if err := o.compensate(ctx, &p, pendingAcc.ID, reason); err != nil {
		return p, err
	}
	return o.repo.GetPayment(ctx, p.ID)
}

// settlePayment atomically records settlement journal entry(ies), updates leg & payment status, and writes outbox.
func (o *Orchestrator) settlePayment(ctx context.Context, p *Payment, leg Leg, res rail.SubmissionResult, pendingAccID string) error {
	// Ensure rail settlement omnibus account exists (ASSET account, overdraft allowed for simulation).
	railSettlementAcc, err := o.ledger.GetOrCreateSystemAccount(
		ctx, p.TenantID,
		fmt.Sprintf("rail:%s:settlement:%s", leg.RailID, p.DestAsset),
		p.DestAsset, ledger.AccountTypeAsset, true,
	)
	if err != nil {
		return err
	}

	var postings []ledger.PostingRequest
	if p.SourceAsset == p.DestAsset {
		// Single-currency settlement:
		//   DEBIT  user:pending (clears user liability)
		//   CREDIT rail:settlement (reduces our omnibus asset at the bank/hot-wallet)
		postings = []ledger.PostingRequest{
			{AccountID: pendingAccID, AssetCode: p.SourceAsset, Direction: ledger.DirectionDebit, Amount: p.SourceAmount},
			{AccountID: railSettlementAcc.ID, AssetCode: p.DestAsset, Direction: ledger.DirectionCredit, Amount: p.DestAmount},
		}
	} else {
		// Cross-border multi-asset settlement (balanced PER asset via Treasury FX Pool accounts):
		//   Source Asset: DEBIT user:pending, CREDIT treasury:fx_pool:{source}
		//   Dest Asset:   DEBIT treasury:fx_pool:{dest}, CREDIT rail:settlement:{dest}
		treasurySrc, err := o.ledger.GetOrCreateSystemAccount(ctx, p.TenantID, fmt.Sprintf("treasury:fx_pool:%s", p.SourceAsset), p.SourceAsset, ledger.AccountTypeAsset, true)
		if err != nil {
			return err
		}
		treasuryDst, err := o.ledger.GetOrCreateSystemAccount(ctx, p.TenantID, fmt.Sprintf("treasury:fx_pool:%s", p.DestAsset), p.DestAsset, ledger.AccountTypeAsset, true)
		if err != nil {
			return err
		}
		postings = []ledger.PostingRequest{
			{AccountID: pendingAccID, AssetCode: p.SourceAsset, Direction: ledger.DirectionDebit, Amount: p.SourceAmount},
			{AccountID: treasurySrc.ID, AssetCode: p.SourceAsset, Direction: ledger.DirectionCredit, Amount: p.SourceAmount},
			{AccountID: treasuryDst.ID, AssetCode: p.DestAsset, Direction: ledger.DirectionDebit, Amount: p.DestAmount},
			{AccountID: railSettlementAcc.ID, AssetCode: p.DestAsset, Direction: ledger.DirectionCredit, Amount: p.DestAmount},
		}
	}

	targetStatus := StatusSubmittedToRail
	if res.Status == "SETTLED" {
		targetStatus = StatusCompleted
	}

	return o.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if err := o.repo.UpdateLeg(txCtx, leg.ID, res.Status, res.RailTxID, ""); err != nil {
			return err
		}

		// Journal Entry #2: Capture & Settle (linked to both payment_id and payment_leg_id).
		_, err := o.ledger.PostJournalEntry(txCtx, ledger.PostJournalRequest{
			TenantID:       p.TenantID,
			PaymentID:      &p.ID,
			PaymentLegID:   &leg.ID,
			IdempotencyKey: fmt.Sprintf("settle:%s:%s", p.ID, leg.ID),
			ReferenceType:  "SETTLEMENT",
			ReferenceID:    p.ID,
			Description:    fmt.Sprintf("Settle payment %s via rail %s (tx=%s)", p.ID, leg.RailID, res.RailTxID),
			Postings:       postings,
		})
		if err != nil {
			return err
		}

		p.Version, err = o.repo.UpdatePaymentStatus(txCtx, p.ID, p.Status, targetStatus, p.Version, leg.RailID, "rail settlement confirmed")
		if err != nil {
			return err
		}
		p.Status = targetStatus
		p.DestRailID = leg.RailID

		if o.outbox != nil {
			return o.outbox.Enqueue(txCtx, "PAYMENT", p.ID, "payment.completed", map[string]any{
				"payment_id": p.ID,
				"rail_id":    leg.RailID,
				"rail_tx_id": res.RailTxID,
				"status":     p.Status,
			})
		}
		return nil
	})
}

// compensate runs the Saga rollback: moves reserved funds from user:pending back to user:available.
func (o *Orchestrator) compensate(ctx context.Context, p *Payment, pendingAccID, reason string) error {
	o.log.Warn("running payment compensation saga (releasing reserved funds)",
		zap.String("payment_id", p.ID), zap.String("reason", reason))

	return o.tx.WithinTx(ctx, func(txCtx context.Context) error {
		var err error
		p.Version, err = o.repo.UpdatePaymentStatus(txCtx, p.ID, p.Status, StatusCompensating, p.Version, "", reason)
		if err != nil {
			return err
		}
		p.Status = StatusCompensating

		// Release Journal Entry: DEBIT user:pending, CREDIT user:available.
		_, err = o.ledger.PostJournalEntry(txCtx, ledger.PostJournalRequest{
			TenantID:       p.TenantID,
			PaymentID:      &p.ID,
			IdempotencyKey: fmt.Sprintf("release:%s", p.ID),
			ReferenceType:  "REVERSAL",
			ReferenceID:    p.ID,
			Description:    fmt.Sprintf("Release reserved funds for failed payment %s: %s", p.ID, reason),
			Postings: []ledger.PostingRequest{
				{AccountID: pendingAccID, AssetCode: p.SourceAsset, Direction: ledger.DirectionDebit, Amount: p.SourceAmount},
				{AccountID: p.SourceAccountID, AssetCode: p.SourceAsset, Direction: ledger.DirectionCredit, Amount: p.SourceAmount},
			},
		})
		if err != nil {
			return err
		}

		p.Version, err = o.repo.UpdatePaymentStatus(txCtx, p.ID, StatusCompensating, StatusFailed, p.Version, "", reason)
		if err != nil {
			return err
		}
		p.Status = StatusFailed
		p.FailureReason = reason

		if o.outbox != nil {
			return o.outbox.Enqueue(txCtx, "PAYMENT", p.ID, "payment.failed", map[string]any{
				"payment_id": p.ID,
				"reason":     reason,
			})
		}
		return nil
	})
}

func (o *Orchestrator) transitionManualReview(ctx context.Context, p *Payment, railID, reason string) error {
	return o.tx.WithinTx(ctx, func(txCtx context.Context) error {
		var err error
		if p.Status == StatusFundsReserved {
			p.Version, err = o.repo.UpdatePaymentStatus(txCtx, p.ID, p.Status, StatusSubmittedToRail, p.Version, railID, "ambiguous rail response")
			if err != nil {
				return err
			}
			p.Status = StatusSubmittedToRail
		}
		p.Version, err = o.repo.UpdatePaymentStatus(txCtx, p.ID, p.Status, StatusManualReview, p.Version, railID, reason)
		if err != nil {
			return err
		}
		p.Status = StatusManualReview
		return nil
	})
}

// GetPayment retrieves a payment with all its execution legs.
func (o *Orchestrator) GetPayment(ctx context.Context, paymentID string) (Payment, error) {
	return o.repo.GetPayment(ctx, paymentID)
}
