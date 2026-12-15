package compliance

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/ndhaka007/payments/internal/rail"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type Decision string

const (
	DecisionAllow  Decision = "ALLOW"
	DecisionDeny   Decision = "DENY"
	DecisionReview Decision = "REVIEW"
)

var (
	ErrDenied = errors.New("compliance: payment blocked by compliance policy")
	ErrReview = errors.New("compliance: payment held for manual compliance review")
)

// Request is the pre-flight compliance evaluation payload.
type Request struct {
	TenantID        string
	SourceAccountID string
	SourceAsset     string
	SourceAmount    *big.Int
	DestAsset       string
	Destination     rail.Destination
}

// Result is returned by each Rule in the Chain of Responsibility.
type Result struct {
	Decision Decision
	RuleName string
	Reason   string
}

// Rule is one link in the Compliance Chain of Responsibility.
type Rule interface {
	Name() string
	Evaluate(ctx context.Context, req Request) (Result, error)
}

// Pipeline executes compliance rules sequentially and short-circuits on DENY or REVIEW.
type Pipeline struct {
	rules []Rule
	log   *zap.Logger
}

func NewPipeline(rules ...Rule) *Pipeline {
	return &Pipeline{
		rules: rules,
		log:   logger.Default().With(zap.String("component", "compliance")),
	}
}

func (p *Pipeline) Evaluate(ctx context.Context, req Request) (Result, error) {
	for _, r := range p.rules {
		res, err := r.Evaluate(ctx, req)
		if err != nil {
			return Result{}, fmt.Errorf("compliance rule %s: %w", r.Name(), err)
		}
		if res.Decision != DecisionAllow {
			p.log.Warn("compliance rule triggered",
				zap.String("rule", r.Name()),
				zap.String("decision", string(res.Decision)),
				zap.String("reason", res.Reason),
			)
			return res, nil
		}
	}
	return Result{Decision: DecisionAllow}, nil
}

// SanctionsRule blocks known sanctioned wallet addresses, IBAN prefixes, or beneficiary names.
type SanctionsRule struct {
	blockedWallets map[string]bool
	blockedNames   []string
}

func NewSanctionsRule(blockedWallets, blockedNames []string) *SanctionsRule {
	w := make(map[string]bool, len(blockedWallets))
	for _, addr := range blockedWallets {
		w[strings.ToLower(strings.TrimSpace(addr))] = true
	}
	return &SanctionsRule{blockedWallets: w, blockedNames: blockedNames}
}

func (r *SanctionsRule) Name() string { return "sanctions_screening" }

func (r *SanctionsRule) Evaluate(_ context.Context, req Request) (Result, error) {
	if addr := strings.ToLower(strings.TrimSpace(req.Destination.WalletAddress)); addr != "" && r.blockedWallets[addr] {
		return Result{Decision: DecisionDeny, RuleName: r.Name(), Reason: "destination wallet is on sanctions list"}, nil
	}
	name := strings.ToLower(req.Destination.BeneficiaryName)
	for _, banned := range r.blockedNames {
		if banned != "" && strings.Contains(name, strings.ToLower(banned)) {
			return Result{Decision: DecisionDeny, RuleName: r.Name(), Reason: "beneficiary matched sanctions screening"}, nil
		}
	}
	return Result{Decision: DecisionAllow, RuleName: r.Name()}, nil
}

// AmountLimitRule holds high-value payments above ReviewThreshold for manual review
// and denies payments above HardMax.
type AmountLimitRule struct {
	reviewThreshold map[string]*big.Int
	hardMax         map[string]*big.Int
}

func NewAmountLimitRule(reviewThreshold, hardMax map[string]*big.Int) *AmountLimitRule {
	return &AmountLimitRule{reviewThreshold: reviewThreshold, hardMax: hardMax}
}

func (r *AmountLimitRule) Name() string { return "amount_limits" }

func (r *AmountLimitRule) Evaluate(_ context.Context, req Request) (Result, error) {
	if maxVal, ok := r.hardMax[req.SourceAsset]; ok && req.SourceAmount.Cmp(maxVal) > 0 {
		return Result{
			Decision: DecisionDeny,
			RuleName: r.Name(),
			Reason:   fmt.Sprintf("amount %s exceeds hard limit %s for %s", req.SourceAmount.String(), maxVal.String(), req.SourceAsset),
		}, nil
	}
	if revVal, ok := r.reviewThreshold[req.SourceAsset]; ok && req.SourceAmount.Cmp(revVal) > 0 {
		return Result{
			Decision: DecisionReview,
			RuleName: r.Name(),
			Reason:   fmt.Sprintf("amount %s exceeds review threshold %s for %s", req.SourceAmount.String(), revVal.String(), req.SourceAsset),
		}, nil
	}
	return Result{Decision: DecisionAllow, RuleName: r.Name()}, nil
}

// VelocityRule enforces max payments per account per hour using Redis (degrades gracefully if Redis is nil).
type VelocityRule struct {
	rdb        *redis.Client
	maxPerHour int64
}

func NewVelocityRule(rdb *redis.Client, maxPerHour int64) *VelocityRule {
	return &VelocityRule{rdb: rdb, maxPerHour: maxPerHour}
}

func (r *VelocityRule) Name() string { return "account_velocity" }

func (r *VelocityRule) Evaluate(ctx context.Context, req Request) (Result, error) {
	if r.rdb == nil || r.maxPerHour <= 0 {
		return Result{Decision: DecisionAllow, RuleName: r.Name()}, nil
	}
	hourBucket := time.Now().UTC().Unix() / 3600
	key := fmt.Sprintf("comp:vel:%s:%d", req.SourceAccountID, hourBucket)
	cnt, err := r.rdb.Incr(ctx, key).Result()
	if err != nil {
		return Result{Decision: DecisionAllow, RuleName: r.Name()}, nil // Fail-open on Redis blip
	}
	if cnt == 1 {
		_ = r.rdb.Expire(ctx, key, 65*time.Minute).Err()
	}
	if cnt > r.maxPerHour {
		return Result{
			Decision: DecisionDeny,
			RuleName: r.Name(),
			Reason:   fmt.Sprintf("account exceeded hourly velocity limit (%d/hr)", r.maxPerHour),
		}, nil
	}
	return Result{Decision: DecisionAllow, RuleName: r.Name()}, nil
}
