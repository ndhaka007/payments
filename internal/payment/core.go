package payment

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ndhaka007/payments/internal/compliance"
	"github.com/ndhaka007/payments/internal/health"
	"github.com/ndhaka007/payments/internal/ledger"
	"github.com/ndhaka007/payments/internal/ledger/account"
	"github.com/ndhaka007/payments/internal/ledger/posting"
	"github.com/ndhaka007/payments/internal/outbox"
	"github.com/ndhaka007/payments/internal/payment/history"
	"github.com/ndhaka007/payments/internal/payment/legs"
	"github.com/ndhaka007/payments/internal/payment/payments"
	"github.com/ndhaka007/payments/internal/quote"
	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/ndhaka007/payments/pkg/money"
	"github.com/ndhaka007/payments/pkg/types"
	"go.uber.org/zap"
)

// Details combines a payment entity with all of its execution legs.
type Details struct {
	Payment payments.Entity
	Legs    []legs.Entity
}

// Core is the Saga Orchestrator coordinating single-responsibility sub-entities:
//   - payments.Core      (owns `payments` table + FSM)
//   - legs.Core          (owns `payment_legs` table)
//   - history.Repository (owns `payment_status_history` table)
//   - quote.Core         (owns `quotes` table — TTL-locked FX & fee consumption)
//   - ledger.Core        (owns double-entry `accounts`, `journal_entries`, `postings`)
//   - outbox.Writer      (owns `outbox_events` -> Kafka)
//
// All multi-table mutations are wrapped in `tx.WithinTx` so either all commit or none do.
type Core struct {
	payments   *payments.Core
	legs       *legs.Core
	history    history.Repository
	quotes     *quote.Core
	compliance *compliance.Pipeline
	ledger     *ledger.Core
	router     *rail.SmartRouter
	outbox     outbox.Writer
	tx         store.TxManager
	log        *zap.Logger
}

func NewCore(
	payCore *payments.Core,
	legCore *legs.Core,
	histRepo history.Repository,
	quoteCore *quote.Core,
	ledgerCore *ledger.Core,
	router *rail.SmartRouter,
	outboxWriter outbox.Writer,
	tx store.TxManager,
) *Core {
	return &Core{
		payments: payCore,
		legs:     legCore,
		history:  histRepo,
		quotes:   quoteCore,
		ledger:   ledgerCore,
		router:   router,
		outbox:   outboxWriter,
		tx:       tx,
		log:      logger.Default().With(zap.String("component", "payment_orchestrator")),
	}
}

// SetCompliance attaches an optional pre-flight Compliance & Risk pipeline.
func (c *Core) SetCompliance(pipe *compliance.Pipeline) {
	c.compliance = pipe
}

// Execute runs the full payment saga: Validate -> Route -> Reserve -> Dispatch (Safe Failover) -> Settle/Compensate.
func (c *Core) Execute(ctx context.Context, in payments.CreateInput) (Details, error) {
	if err := in.Validate(); err != nil {
		return Details{}, err
	}

	srcAmt, err := money.Parse(in.SourceAmount, in.SourceAsset)
	if err != nil {
		return Details{}, err
	}
	destAsset := in.DestAsset
	if destAsset == "" {
		destAsset = in.SourceAsset
	}
	destAmt := srcAmt
	if in.DestAmount != "" {
		destAmt, err = money.Parse(in.DestAmount, destAsset)
		if err != nil {
			return Details{}, err
		}
	}

	// If a QuoteID is supplied, validate & lock its authoritative DestAmount + FeeAmount.
	var feeAmt *big.Int
	var consumedQuote *quote.Entity
	if in.QuoteID != nil && *in.QuoteID != "" && c.quotes != nil {
		q, err := c.quotes.Get(ctx, *in.QuoteID)
		if err != nil {
			return Details{}, err
		}
		if q.SourceAsset != in.SourceAsset || q.SourceAmount.Cmp(srcAmt.Value) != 0 {
			return Details{}, fmt.Errorf("payment: source amount/asset does not match locked quote %s", q.ID)
		}
		destAsset = q.DestAsset
		destAmt = money.Amount{Value: new(big.Int).Set(q.DestAmount.Int), Asset: q.DestAsset}
		if q.FeeAmount.Int != nil && q.FeeAmount.Sign() > 0 {
			feeAmt = new(big.Int).Set(q.FeeAmount.Int)
		}
		consumedQuote = &q
	}

	// 0. Pre-flight Compliance & Risk Pipeline (Chain of Responsibility) BEFORE reserving funds.
	if c.compliance != nil {
		compRes, err := c.compliance.Evaluate(ctx, compliance.Request{
			TenantID:        in.TenantID,
			SourceAccountID: in.SourceAccountID,
			SourceAsset:     in.SourceAsset,
			SourceAmount:    srcAmt.Value,
			DestAsset:       destAsset,
			Destination:     in.Destination,
		})
		if err != nil {
			return Details{}, err
		}
		if compRes.Decision == compliance.DecisionDeny {
			return Details{}, fmt.Errorf("%w: %s", compliance.ErrDenied, compRes.Reason)
		}
		if compRes.Decision == compliance.DecisionReview {
			// Persist payment in COMPLIANCE_PENDING without locking funds until ops approves.
			held := payments.Entity{
				ID: id.NewPayment(), TenantID: in.TenantID, IdempotencyKey: in.IdempotencyKey,
				SourceAccountID: in.SourceAccountID, SourceAsset: in.SourceAsset, SourceAmount: types.FromBigInt(srcAmt.Value),
				DestAsset: destAsset, DestAmount: types.FromBigInt(destAmt.Value), DestRailID: in.PreferredRailID,
				DestDetails: types.EncryptedJSON[rail.Destination]{Data: in.Destination},
				QuoteID: in.QuoteID, Status: payments.StatusCompliancePending, FailureReason: compRes.Reason,
			}
			_ = c.tx.WithinTx(ctx, func(txCtx context.Context) error {
				if err := c.payments.Create(txCtx, held); err != nil {
					return err
				}
				return c.history.Record(txCtx, held.ID, nil, string(payments.StatusCompliancePending), compRes.Reason)
			})
			return Details{Payment: held}, nil
		}
	}

	// 1. Ask Smart Router for ranked healthy candidate rails BEFORE locking funds.
	candidates, err := c.router.Route(ctx, rail.RouteRequest{
		Asset:           destAsset,
		PreferredRailID: in.PreferredRailID,
		RequirePayout:   true,
	})
	if err != nil {
		return Details{}, fmt.Errorf("payment.Execute routing: %w", err)
	}

	primaryAdapter := candidates[0].Adapter
	if err := primaryAdapter.ValidateDestination(ctx, in.Destination); err != nil {
		return Details{}, err
	}

	pendingAcc, err := c.ledger.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
		TenantID:       in.TenantID,
		Code:           fmt.Sprintf("hold:%s:pending:%s", in.SourceAccountID, in.SourceAsset),
		AssetCode:      in.SourceAsset,
		AccountType:    account.TypeLiability,
		AllowOverdraft: false,
	})
	if err != nil {
		return Details{}, fmt.Errorf("payment.Execute pending account: %w", err)
	}

	// 2. STEP 1 (Atomic Transaction): Create payment + history + Reserve Journal Entry + Outbox.
	p := payments.Entity{
		ID:              id.NewPayment(),
		TenantID:        in.TenantID,
		IdempotencyKey:  in.IdempotencyKey,
		SourceAccountID: in.SourceAccountID,
		SourceAsset:     in.SourceAsset,
		SourceAmount:    types.FromBigInt(srcAmt.Value),
		DestAsset:       destAsset,
		DestAmount:      types.FromBigInt(destAmt.Value),
		DestRailID:      primaryAdapter.Capabilities().RailID,
		DestDetails:     types.EncryptedJSON[rail.Destination]{Data: in.Destination},
		QuoteID:         in.QuoteID,
		Status:          payments.StatusCreated,
		Metadata:        types.JSONMap(in.Metadata),
	}

	err = c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		// Atomically consume locked FX quote so it cannot be expired or replayed.
		if consumedQuote != nil {
			if _, err := c.quotes.Consume(txCtx, consumedQuote.ID); err != nil {
				return err
			}
		}

		if err := c.payments.Create(txCtx, p); err != nil {
			return err
		}
		if err := c.history.Record(txCtx, p.ID, nil, string(payments.StatusCreated), "payment created"); err != nil {
			return err
		}

		_, err := c.ledger.Post(txCtx, ledger.PostRequest{
			TenantID:       in.TenantID,
			PaymentID:      &p.ID,
			IdempotencyKey: fmt.Sprintf("reserve:%s", p.ID),
			ReferenceType:  "RESERVE",
			ReferenceID:    p.ID,
			Description:    fmt.Sprintf("Reserve %s %s for payment %s", p.SourceAmount.String(), p.SourceAsset, p.ID),
			Postings: []posting.Request{
				{AccountID: p.SourceAccountID, AssetCode: p.SourceAsset, Direction: account.DirectionDebit, Amount: p.SourceAmount.Int},
				{AccountID: pendingAcc.ID, AssetCode: p.SourceAsset, Direction: account.DirectionCredit, Amount: p.SourceAmount.Int},
			},
		})
		if err != nil {
			return err
		}

		p.Version, err = c.transitionWithHistory(txCtx, p.ID, payments.StatusCreated, payments.StatusFundsReserved, p.Version, p.DestRailID, "funds reserved in ledger")
		if err != nil {
			return err
		}
		p.Status = payments.StatusFundsReserved

		if c.outbox != nil {
			return c.outbox.Enqueue(txCtx, "PAYMENT", p.ID, "payment.funds_reserved", map[string]any{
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
		c.log.Warn("payment reserve failed", zap.String("payment_id", p.ID), zap.Error(err))
		return Details{}, err
	}

	c.log.Info("payment funds reserved; dispatching to smart router candidates",
		zap.String("payment_id", p.ID),
		zap.String("source_asset", p.SourceAsset),
		zap.String("dest_asset", p.DestAsset),
		zap.Int("candidates", len(candidates)),
	)

	// 3. STEP 2: Dispatch to candidate rails OUTSIDE DB transaction with Safe Failover.
	var lastErr error
	for idx, cand := range candidates {
		adapter := cand.Adapter
		railID := adapter.Capabilities().RailID

		leg := legs.Entity{
			ID:          id.NewLeg(),
			PaymentID:   p.ID,
			LegIndex:    idx + 1,
			LegType:     "PAYOUT",
			RailID:      railID,
			ExternalRef: fmt.Sprintf("%s_L%d", p.ID, idx+1),
			AssetCode:   p.DestAsset,
			Amount:      types.FromBigInt(p.DestAmount.Int),
			Status:      "PENDING",
		}
		if err := c.legs.Create(ctx, leg); err != nil {
			return Details{}, err
		}

		start := time.Now()
		res, railErr := adapter.InitiatePayout(ctx, rail.PayoutRequest{
			PaymentID:   p.ID,
			LegID:       leg.ID,
			ExternalRef: leg.ExternalRef,
			Asset:       p.DestAsset,
			Amount:      p.DestAmount.Int,
			Destination: p.DestDetails.Data,
		})
		latency := time.Since(start)

		if railErr != nil {
			lastErr = railErr
			var rErr *rail.RailError
			if errors.As(railErr, &rErr) {
				c.router.RecordOutcome(ctx, railID, false, latency)

				switch rErr.Class {
				case rail.FailurePreExec:
					_ = c.legs.UpdateStatus(ctx, leg.ID, "FAILED", "", rErr.Code)
					c.log.Warn("rail pre-exec outage; failing over to next healthy rail",
						zap.String("payment_id", p.ID), zap.String("failed_rail", railID), zap.String("code", rErr.Code))
					continue

				case rail.FailureAmbiguous:
					_ = c.legs.UpdateStatus(ctx, leg.ID, "STATUS_UNKNOWN", "", rErr.Code)
					_ = c.transitionManualReview(ctx, &p, railID, rErr.Error())
					return c.Get(ctx, p.ID)

				case rail.FailureBusiness:
					_ = c.legs.UpdateStatus(ctx, leg.ID, "FAILED", "", rErr.Code)
					_ = c.compensate(ctx, &p, pendingAcc.ID, rErr.Error())
					return c.Get(ctx, p.ID)
				}
			}

			c.router.RecordOutcome(ctx, railID, false, latency)
			_ = c.legs.UpdateStatus(ctx, leg.ID, "STATUS_UNKNOWN", "", "UNKNOWN_ERROR")
			_ = c.transitionManualReview(ctx, &p, railID, railErr.Error())
			return c.Get(ctx, p.ID)
		}

		c.router.RecordOutcome(ctx, railID, true, latency)
		if err := c.settle(ctx, &p, leg, res, pendingAcc.ID, feeAmt); err != nil {
			return Details{}, err
		}
		return c.Get(ctx, p.ID)
	}

	reason := "all eligible rails unavailable"
	if lastErr != nil {
		reason = lastErr.Error()
	}
	if err := c.compensate(ctx, &p, pendingAcc.ID, reason); err != nil {
		return Details{}, err
	}
	return c.Get(ctx, p.ID)
}

func (c *Core) settle(ctx context.Context, p *payments.Entity, leg legs.Entity, res rail.SubmissionResult, pendingAccID string, feeAmt *big.Int) error {
	// Hot-account striping: distribute lock contention across N settlement shards.
	railSettlementCode := account.StripedCode(
		fmt.Sprintf("rail:%s:settlement:%s", leg.RailID, p.DestAsset),
		p.ID, account.DefaultSystemShards,
	)
	railSettlementAcc, err := c.ledger.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
		TenantID:       p.TenantID,
		Code:           railSettlementCode,
		AssetCode:      p.DestAsset,
		AccountType:    account.TypeAsset,
		AllowOverdraft: true,
	})
	if err != nil {
		return err
	}

	// Net source amount after optional platform FX/tx fee (booked to striped fees:revenue account).
	netSource := new(big.Int).Set(p.SourceAmount.Int)
	var feePosting *posting.Request
	if feeAmt != nil && feeAmt.Sign() > 0 && feeAmt.Cmp(netSource) < 0 {
		feeCode := account.StripedCode(fmt.Sprintf("fees:revenue:%s", p.SourceAsset), p.ID, account.DefaultSystemShards)
		feeAcc, err := c.ledger.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
			TenantID: p.TenantID, Code: feeCode, AssetCode: p.SourceAsset, AccountType: account.TypeRevenue, AllowOverdraft: true,
		})
		if err != nil {
			return err
		}
		netSource.Sub(netSource, feeAmt)
		feePosting = &posting.Request{
			AccountID: feeAcc.ID, AssetCode: p.SourceAsset, Direction: account.DirectionCredit, Amount: feeAmt,
		}
	}

	var lines []posting.Request
	if p.SourceAsset == p.DestAsset {
		lines = []posting.Request{
			{AccountID: pendingAccID, AssetCode: p.SourceAsset, Direction: account.DirectionDebit, Amount: p.SourceAmount.Int},
			{AccountID: railSettlementAcc.ID, AssetCode: p.DestAsset, Direction: account.DirectionCredit, Amount: netSource},
		}
		if feePosting != nil {
			lines = append(lines, *feePosting)
		}
	} else {
		treasurySrc, err := c.ledger.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
			TenantID: p.TenantID, Code: account.StripedCode(fmt.Sprintf("treasury:fx_pool:%s", p.SourceAsset), p.ID, account.DefaultSystemShards),
			AssetCode: p.SourceAsset, AccountType: account.TypeAsset, AllowOverdraft: true,
		})
		if err != nil {
			return err
		}
		treasuryDst, err := c.ledger.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
			TenantID: p.TenantID, Code: account.StripedCode(fmt.Sprintf("treasury:fx_pool:%s", p.DestAsset), p.ID, account.DefaultSystemShards),
			AssetCode: p.DestAsset, AccountType: account.TypeAsset, AllowOverdraft: true,
		})
		if err != nil {
			return err
		}
		lines = []posting.Request{
			{AccountID: pendingAccID, AssetCode: p.SourceAsset, Direction: account.DirectionDebit, Amount: p.SourceAmount.Int},
			{AccountID: treasurySrc.ID, AssetCode: p.SourceAsset, Direction: account.DirectionCredit, Amount: netSource},
			{AccountID: treasuryDst.ID, AssetCode: p.DestAsset, Direction: account.DirectionDebit, Amount: p.DestAmount.Int},
			{AccountID: railSettlementAcc.ID, AssetCode: p.DestAsset, Direction: account.DirectionCredit, Amount: p.DestAmount.Int},
		}
		if feePosting != nil {
			lines = append(lines, *feePosting)
		}
	}

	targetStatus := payments.StatusSubmittedToRail
	if res.Status == "SETTLED" {
		targetStatus = payments.StatusCompleted
	}

	// Atomic settlement transaction across legs + ledger + payments + history + outbox!
	return c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if err := c.legs.UpdateStatus(txCtx, leg.ID, res.Status, res.RailTxID, ""); err != nil {
			return err
		}

		_, err := c.ledger.Post(txCtx, ledger.PostRequest{
			TenantID:       p.TenantID,
			PaymentID:      &p.ID,
			PaymentLegID:   &leg.ID,
			IdempotencyKey: fmt.Sprintf("settle:%s:%s", p.ID, leg.ID),
			ReferenceType:  "SETTLEMENT",
			ReferenceID:    p.ID,
			Description:    fmt.Sprintf("Settle payment %s via rail %s (tx=%s)", p.ID, leg.RailID, res.RailTxID),
			Postings:       lines,
		})
		if err != nil {
			return err
		}

		p.Version, err = c.transitionWithHistory(txCtx, p.ID, p.Status, targetStatus, p.Version, leg.RailID, "rail settlement confirmed")
		if err != nil {
			return err
		}
		p.Status = targetStatus
		p.DestRailID = leg.RailID
		health.DefaultMetrics().PaymentsTotal.WithLabelValues(string(p.Status), p.SourceAsset, p.DestAsset).Inc()

		if c.outbox != nil {
			return c.outbox.Enqueue(txCtx, "PAYMENT", p.ID, "payment.completed", map[string]any{
				"payment_id": p.ID,
				"rail_id":    leg.RailID,
				"rail_tx_id": res.RailTxID,
				"status":     p.Status,
			})
		}
		return nil
	})
}

func (c *Core) compensate(ctx context.Context, p *payments.Entity, pendingAccID, reason string) error {
	c.log.Warn("running payment compensation saga (releasing reserved funds)",
		zap.String("payment_id", p.ID), zap.String("reason", reason))

	return c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		var err error
		p.Version, err = c.transitionWithHistory(txCtx, p.ID, p.Status, payments.StatusCompensating, p.Version, "", reason)
		if err != nil {
			return err
		}
		p.Status = payments.StatusCompensating

		_, err = c.ledger.Post(txCtx, ledger.PostRequest{
			TenantID:       p.TenantID,
			PaymentID:      &p.ID,
			IdempotencyKey: fmt.Sprintf("release:%s", p.ID),
			ReferenceType:  "REVERSAL",
			ReferenceID:    p.ID,
			Description:    fmt.Sprintf("Release reserved funds for failed payment %s: %s", p.ID, reason),
			Postings: []posting.Request{
				{AccountID: pendingAccID, AssetCode: p.SourceAsset, Direction: account.DirectionDebit, Amount: p.SourceAmount.Int},
				{AccountID: p.SourceAccountID, AssetCode: p.SourceAsset, Direction: account.DirectionCredit, Amount: p.SourceAmount.Int},
			},
		})
		if err != nil {
			return err
		}

		p.Version, err = c.transitionWithHistory(txCtx, p.ID, payments.StatusCompensating, payments.StatusFailed, p.Version, "", reason)
		if err != nil {
			return err
		}
		p.Status = payments.StatusFailed
		p.FailureReason = reason
		health.DefaultMetrics().PaymentsTotal.WithLabelValues(string(p.Status), p.SourceAsset, p.DestAsset).Inc()

		if c.outbox != nil {
			return c.outbox.Enqueue(txCtx, "PAYMENT", p.ID, "payment.failed", map[string]any{
				"payment_id": p.ID,
				"reason":     reason,
			})
		}
		return nil
	})
}

func (c *Core) transitionManualReview(ctx context.Context, p *payments.Entity, railID, reason string) error {
	return c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		var err error
		if p.Status == payments.StatusFundsReserved {
			p.Version, err = c.transitionWithHistory(txCtx, p.ID, p.Status, payments.StatusSubmittedToRail, p.Version, railID, "ambiguous rail response")
			if err != nil {
				return err
			}
			p.Status = payments.StatusSubmittedToRail
		}
		p.Version, err = c.transitionWithHistory(txCtx, p.ID, p.Status, payments.StatusManualReview, p.Version, railID, reason)
		if err != nil {
			return err
		}
		p.Status = payments.StatusManualReview
		return nil
	})
}

func (c *Core) transitionWithHistory(ctx context.Context, paymentID string, from, to payments.Status, version int64, railID, reason string) (int64, error) {
	nextVer, err := c.payments.Transition(ctx, paymentID, from, to, version, railID, reason)
	if err != nil {
		return version, err
	}
	fromStr := string(from)
	if err := c.history.Record(ctx, paymentID, &fromStr, string(to), reason); err != nil {
		return version, err
	}
	return nextVer, nil
}

// Get fetches a payment along with all of its execution legs.
func (c *Core) Get(ctx context.Context, paymentID string) (Details, error) {
	p, err := c.payments.GetByID(ctx, paymentID)
	if err != nil {
		return Details{}, err
	}
	l, err := c.legs.ListByPaymentID(ctx, paymentID)
	if err != nil {
		return Details{}, err
	}
	return Details{Payment: p, Legs: l}, nil
}

// HandleRailEvent processes an asynchronous webhook or polled status event from any rail.
// Settles the payment on SETTLED or runs compensation saga on FAILED / NOT_FOUND.
func (c *Core) HandleRailEvent(ctx context.Context, ev rail.Event) error {
	leg, err := c.legs.FindByExternalRef(ctx, ev.ExternalRef)
	if err != nil {
		return fmt.Errorf("payment.HandleRailEvent leg lookup (%s): %w", ev.ExternalRef, err)
	}

	p, err := c.payments.GetByID(ctx, leg.PaymentID)
	if err != nil {
		return err
	}
	// Already terminal — safe idempotent no-op.
	if p.Status == payments.StatusCompleted || p.Status == payments.StatusFailed || p.Status == payments.StatusReversed {
		return nil
	}

	pendingAcc, err := c.ledger.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
		TenantID:       p.TenantID,
		Code:           fmt.Sprintf("hold:%s:pending:%s", p.SourceAccountID, p.SourceAsset),
		AssetCode:      p.SourceAsset,
		AccountType:    account.TypeLiability,
		AllowOverdraft: false,
	})
	if err != nil {
		return err
	}

	switch ev.Type {
	case "SETTLED":
		c.log.Info("async rail settlement event received",
			zap.String("payment_id", p.ID), zap.String("rail_id", ev.RailID), zap.String("tx_id", ev.RailTxID))
		return c.settle(ctx, &p, leg, rail.SubmissionResult{RailTxID: ev.RailTxID, Status: "SETTLED"}, pendingAcc.ID, nil)

	case "FAILED", "NOT_FOUND":
		c.log.Warn("async rail failure event received; compensating",
			zap.String("payment_id", p.ID), zap.String("rail_id", ev.RailID), zap.String("reason", ev.Reason))
		_ = c.legs.UpdateStatus(ctx, leg.ID, "FAILED", ev.RailTxID, ev.Type)
		reason := ev.Reason
		if reason == "" {
			reason = "rail reported " + ev.Type
		}
		return c.compensate(ctx, &p, pendingAcc.ID, reason)

	case "PAYIN_CONFIRMED":
		c.log.Info("async payin confirmed; crediting user account",
			zap.String("payment_id", p.ID), zap.String("rail_id", ev.RailID), zap.String("tx_id", ev.RailTxID))
		return c.settlePayin(ctx, &p, leg, ev.RailTxID)

	default:
		return nil
	}
}

// PayinInput describes an inbound pay-in (Hosted Bank Page or On-Chain Stablecoin deposit).
type PayinInput struct {
	TenantID             string
	IdempotencyKey       string
	DestinationAccountID string
	Asset                string
	Amount               string
	PreferredRailID      string
	RequireHostedPage    bool
	ReturnURL            string
}

// PayinResult returns the created payment ID and rail-specific funding instructions.
type PayinResult struct {
	PaymentID    string
	Status       payments.Status
	RailID       string
	Instructions rail.PayinInstructions
}

// CreatePayin initiates an inbound funding flow (Hosted Bank Page redirect or Stablecoin deposit address).
func (c *Core) CreatePayin(ctx context.Context, in PayinInput) (PayinResult, error) {
	amt, err := money.Parse(in.Amount, in.Asset)
	if err != nil || !amt.IsPositive() {
		return PayinResult{}, fmt.Errorf("payment.CreatePayin: positive integer amount required")
	}

	cands, err := c.router.Route(ctx, rail.RouteRequest{
		Asset:           in.Asset,
		PreferredRailID: in.PreferredRailID,
		RequirePayin:    true,
		RequireHosted:   in.RequireHostedPage,
	})
	if err != nil {
		return PayinResult{}, err
	}

	adapter := cands[0].Adapter
	railID := adapter.Capabilities().RailID
	payID := id.NewPayment()
	legID := id.NewLeg()
	extRef := payID + "_IN1"

	instr, err := adapter.InitiatePayin(ctx, rail.PayinRequest{
		PaymentID:   payID,
		LegID:       legID,
		ExternalRef: extRef,
		Asset:       in.Asset,
		Amount:      amt.Value,
		ReturnURL:   in.ReturnURL,
	})
	if err != nil {
		return PayinResult{}, err
	}

	p := payments.Entity{
		ID:              payID,
		TenantID:        in.TenantID,
		IdempotencyKey:  in.IdempotencyKey,
		SourceAccountID: in.DestinationAccountID, // Target user account to credit upon PAYIN_CONFIRMED
		SourceAsset:     in.Asset,
		SourceAmount:    types.FromBigInt(amt.Value),
		DestAsset:       in.Asset,
		DestAmount:      types.FromBigInt(amt.Value),
		DestRailID:      railID,
		Status:          payments.StatusAwaitingCustomerAction,
	}
	leg := legs.Entity{
		ID:          legID,
		PaymentID:   payID,
		LegIndex:    1,
		LegType:     "PAYIN",
		RailID:      railID,
		ExternalRef: extRef,
		RedirectURL: instr.RedirectURL,
		AssetCode:   in.Asset,
		Amount:      types.FromBigInt(amt.Value),
		Status:      "PENDING",
	}

	err = c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if err := c.payments.Create(txCtx, p); err != nil {
			return err
		}
		if err := c.history.Record(txCtx, p.ID, nil, string(payments.StatusAwaitingCustomerAction), "payin initiated"); err != nil {
			return err
		}
		return c.legs.Create(txCtx, leg)
	})
	if err != nil {
		return PayinResult{}, err
	}

	return PayinResult{
		PaymentID:    payID,
		Status:       p.Status,
		RailID:       railID,
		Instructions: instr,
	}, nil
}

func (c *Core) settlePayin(ctx context.Context, p *payments.Entity, leg legs.Entity, railTxID string) error {
	clearingCode := account.StripedCode(fmt.Sprintf("rail:%s:clearing:%s", leg.RailID, p.DestAsset), p.ID, account.DefaultSystemShards)
	clearingAcc, err := c.ledger.Accounts.GetOrCreateSystem(ctx, account.CreateInput{
		TenantID: p.TenantID, Code: clearingCode, AssetCode: p.DestAsset, AccountType: account.TypeAsset, AllowOverdraft: true,
	})
	if err != nil {
		return err
	}

	return c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if err := c.legs.UpdateStatus(txCtx, leg.ID, "SETTLED", railTxID, ""); err != nil {
			return err
		}
		// Double-entry payin credit: DEBIT rail:clearing (ASSET+), CREDIT user:available (LIABILITY+)
		_, err := c.ledger.Post(txCtx, ledger.PostRequest{
			TenantID: p.TenantID, PaymentID: &p.ID, PaymentLegID: &leg.ID,
			IdempotencyKey: fmt.Sprintf("payin:%s:%s", p.ID, leg.ID),
			ReferenceType:  "PAYIN", ReferenceID: p.ID,
			Description:    fmt.Sprintf("Payin confirmed via %s (tx=%s)", leg.RailID, railTxID),
			Postings: []posting.Request{
				{AccountID: clearingAcc.ID, AssetCode: p.DestAsset, Direction: account.DirectionDebit, Amount: p.DestAmount.Int},
				{AccountID: p.SourceAccountID, AssetCode: p.DestAsset, Direction: account.DirectionCredit, Amount: p.DestAmount.Int},
			},
		})
		if err != nil {
			return err
		}
		p.Version, err = c.transitionWithHistory(txCtx, p.ID, p.Status, payments.StatusFundsReserved, p.Version, leg.RailID, "payin confirmed")
		if err != nil {
			return err
		}
		p.Version, err = c.transitionWithHistory(txCtx, p.ID, payments.StatusFundsReserved, payments.StatusCompleted, p.Version, leg.RailID, "user credited")
		if err != nil {
			return err
		}
		p.Status = payments.StatusCompleted
		if c.outbox != nil {
			return c.outbox.Enqueue(txCtx, "PAYMENT", p.ID, "payment.completed", map[string]any{
				"payment_id": p.ID, "rail_id": leg.RailID, "rail_tx_id": railTxID, "status": p.Status,
			})
		}
		return nil
	})
}

// Refund posts an immutable reversing journal entry for a COMPLETED payment and transitions it to REVERSED.
func (c *Core) Refund(ctx context.Context, tenantID, paymentID, idempotencyKey, reason string) (Details, error) {
	p, err := c.payments.GetByID(ctx, paymentID)
	if err != nil {
		return Details{}, err
	}
	if p.Status != payments.StatusCompleted {
		return Details{}, fmt.Errorf("%w: only COMPLETED payments can be refunded (current=%s)", payments.ErrInvalidTransition, p.Status)
	}

	settlementEntry, err := c.ledger.FindJournalByPaymentAndType(ctx, p.ID, "SETTLEMENT")
	if err != nil || settlementEntry == nil {
		return Details{}, fmt.Errorf("payment.Refund: settlement journal entry not found for %s", p.ID)
	}

	if idempotencyKey == "" {
		idempotencyKey = "refund:" + p.ID
	}

	err = c.tx.WithinTx(ctx, func(txCtx context.Context) error {
		// 1. Reverse settlement journal entry (rail:settlement -> user:pending)
		if _, err := c.ledger.Reverse(txCtx, tenantID, settlementEntry.ID, idempotencyKey+":settle", reason); err != nil {
			return err
		}
		// 2. Also reverse the initial reserve entry (user:pending -> user:available) so user gets funds back!
		reserveEntry, _ := c.ledger.FindJournalByPaymentAndType(txCtx, p.ID, "RESERVE")
		if reserveEntry != nil {
			if _, err := c.ledger.Reverse(txCtx, tenantID, reserveEntry.ID, idempotencyKey+":reserve", reason); err != nil {
				return err
			}
		}

		p.Version, err = c.transitionWithHistory(txCtx, p.ID, payments.StatusCompleted, payments.StatusReversed, p.Version, "", reason)
		if err != nil {
			return err
		}
		p.Status = payments.StatusReversed
		health.DefaultMetrics().PaymentsTotal.WithLabelValues(string(p.Status), p.SourceAsset, p.DestAsset).Inc()

		if c.outbox != nil {
			return c.outbox.Enqueue(txCtx, "PAYMENT", p.ID, "payment.reversed", map[string]any{
				"payment_id": p.ID, "reason": reason, "status": p.Status,
			})
		}
		return nil
	})
	if err != nil {
		return Details{}, err
	}
	return c.Get(ctx, p.ID)
}

// PollUnknownLegs queries rails for legs stuck in STATUS_UNKNOWN (ambiguous 504 timeouts)
// and resolves them via HandleRailEvent without risking double payouts.
func (c *Core) PollUnknownLegs(ctx context.Context, registry *rail.Registry, limit int) (int, error) {
	unknown, err := c.legs.ListByStatus(ctx, "STATUS_UNKNOWN", limit)
	if err != nil {
		return 0, err
	}

	resolved := 0
	for _, leg := range unknown {
		adapter, ok := registry.Get(leg.RailID)
		if !ok {
			continue
		}
		st, err := adapter.GetTransferStatus(ctx, leg.ExternalRef)
		if err != nil {
			c.log.Warn("status poll failed for unknown leg", zap.String("leg_id", leg.ID), zap.Error(err))
			continue
		}
		if st.Status == "SETTLED" || st.Status == "FAILED" || st.Status == "NOT_FOUND" {
			if err := c.HandleRailEvent(ctx, rail.Event{
				RailID:      leg.RailID,
				ExternalRef: leg.ExternalRef,
				RailTxID:    st.RailTxID,
				Type:        st.Status,
				Reason:      st.Reason,
			}); err != nil {
				c.log.Error("failed to resolve polled leg", zap.String("leg_id", leg.ID), zap.Error(err))
				continue
			}
			resolved++
		}
	}
	return resolved, nil
}
