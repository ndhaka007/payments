package reconciler

import (
	"context"
	"time"

	"github.com/ndhaka007/payments/internal/health"
	"github.com/ndhaka007/payments/pkg/logger"
	"go.uber.org/zap"
	"gorm.io/gorm"
)

// Report summarizes one continuous financial invariant verification sweep.
type Report struct {
	UnbalancedAssets int64
	DriftedAccounts  int64
}

// Core continuously verifies fundamental double-entry ledger invariants against PostgreSQL:
//  1. Global zero-sum: SUM(DEBIT) == SUM(CREDIT) per asset_code across all postings.
//  2. Materialized balance drift: account_balances.posted_balance == SUM(postings) per account.
type Core struct {
	db       *gorm.DB
	interval time.Duration
	log      *zap.Logger
}

func NewCore(db *gorm.DB, interval time.Duration) *Core {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	return &Core{
		db:       db,
		interval: interval,
		log:      logger.Default().With(zap.String("component", "ledger_reconciler")),
	}
}

// CheckOnce runs both invariant checks and updates the Prometheus gauge.
func (c *Core) CheckOnce(ctx context.Context) (Report, error) {
	var rep Report

	// Check 1: Global zero-sum per asset_code
	err := c.db.WithContext(ctx).Raw(`
		SELECT COUNT(*) FROM (
			SELECT asset_code,
			       SUM(CASE WHEN direction = 'DEBIT'  THEN amount ELSE 0 END) AS total_debit,
			       SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE 0 END) AS total_credit
			FROM postings
			GROUP BY asset_code
		) t
		WHERE t.total_debit <> t.total_credit
	`).Scan(&rep.UnbalancedAssets).Error
	if err != nil {
		return rep, err
	}

	// Check 2: Materialized account_balances vs append-only postings sum
	err = c.db.WithContext(ctx).Raw(`
		SELECT COUNT(*) FROM accounts a
		JOIN account_balances b ON b.account_id = a.id
		LEFT JOIN (
			SELECT account_id,
			       SUM(CASE WHEN direction = 'DEBIT' THEN amount ELSE -amount END) AS debit_net
			FROM postings
			GROUP BY account_id
		) p ON p.account_id = a.id
		WHERE b.posted_balance <> CASE
			WHEN a.normal_balance = 'DEBIT' THEN COALESCE(p.debit_net, 0)
			ELSE -COALESCE(p.debit_net, 0)
		END
	`).Scan(&rep.DriftedAccounts).Error
	if err != nil {
		return rep, err
	}

	metrics := health.DefaultMetrics()
	metrics.LedgerInvariantViolations.WithLabelValues("zero_sum").Set(float64(rep.UnbalancedAssets))
	metrics.LedgerInvariantViolations.WithLabelValues("balance_drift").Set(float64(rep.DriftedAccounts))

	if rep.UnbalancedAssets > 0 || rep.DriftedAccounts > 0 {
		c.log.Error("CRITICAL: ledger financial invariant violation detected!",
			zap.Int64("unbalanced_assets", rep.UnbalancedAssets),
			zap.Int64("drifted_accounts", rep.DriftedAccounts),
		)
	} else {
		c.log.Debug("ledger invariant check passed (zero-sum=OK, drift=0)")
	}
	return rep, nil
}

// Run executes CheckOnce periodically until ctx is canceled.
func (c *Core) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()

	c.log.Info("ledger invariant reconciler started", zap.Duration("interval", c.interval))
	for {
		select {
		case <-ctx.Done():
			c.log.Info("ledger invariant reconciler stopping")
			return nil
		case <-ticker.C:
			if _, err := c.CheckOnce(ctx); err != nil {
				c.log.Warn("ledger invariant check failed", zap.Error(err))
			}
		}
	}
}
