package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrInProgress      = errors.New("idempotency: request with this key is currently in progress")
	ErrPayloadMismatch = errors.New("idempotency: key was previously used with a different request payload")
)

// CachedResponse holds a previously completed response for replay.
type CachedResponse struct {
	StatusCode int
	Body       []byte
}

// Entity is the single unified domain & GORM model for `idempotency_keys`.
type Entity struct {
	TenantID       string    `gorm:"column:tenant_id;primaryKey"`
	Endpoint       string    `gorm:"column:endpoint;primaryKey"`
	IdempotencyKey string    `gorm:"column:idempotency_key;primaryKey"`
	RequestHash    string    `gorm:"column:request_hash"`
	Status         string    `gorm:"column:status"`
	ResponseCode   *int      `gorm:"column:response_code"`
	ResponseBody   []byte    `gorm:"column:response_body;type:jsonb"`
	ExpiresAt      time.Time `gorm:"column:expires_at"`
	CreatedAt      time.Time `gorm:"column:created_at"`
}

func (Entity) TableName() string { return "idempotency_keys" }

//go:generate mockgen -source=store.go -destination=mocks/mock_store.go -package=mocks

// Store provides defense-in-depth idempotency (Redis fast-path lock + PostgreSQL durable store).
type Store interface {
	Acquire(ctx context.Context, tenantID, endpoint, key, requestHash string, ttl time.Duration) (*CachedResponse, error)
	Complete(ctx context.Context, tenantID, endpoint, key string, statusCode int, body []byte) error
	Release(ctx context.Context, tenantID, endpoint, key string) error
}

// HashPayload returns the canonical SHA-256 hex digest of a request body.
func HashPayload(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// HybridStore combines Redis (fast distributed lock) + GORM/PostgreSQL (durable replay store).
type HybridStore struct {
	db    *gorm.DB
	redis *redis.Client
	log   *zap.Logger
}

func NewHybridStore(db *gorm.DB, rdb *redis.Client) *HybridStore {
	return &HybridStore{
		db:    db,
		redis: rdb,
		log:   logger.Default().With(zap.String("component", "idempotency")),
	}
}

func redisLockKey(tenantID, endpoint, key string) string {
	return fmt.Sprintf("idem:lock:%s:%s:%s", tenantID, endpoint, key)
}

func (s *HybridStore) Acquire(ctx context.Context, tenantID, endpoint, key, requestHash string, ttl time.Duration) (*CachedResponse, error) {
	db := store.DB(ctx, s.db)
	var row Entity
	err := db.
		Where("tenant_id = ? AND endpoint = ? AND idempotency_key = ? AND expires_at > NOW()", tenantID, endpoint, key).
		First(&row).Error

	if err == nil {
		if row.RequestHash != requestHash {
			s.log.Warn("idempotency payload mismatch",
				zap.String("tenant_id", tenantID), zap.String("endpoint", endpoint), zap.String("key", key))
			return nil, ErrPayloadMismatch
		}
		if row.Status == "COMPLETED" && row.ResponseCode != nil {
			s.log.Info("idempotency replay hit",
				zap.String("tenant_id", tenantID), zap.String("endpoint", endpoint), zap.String("key", key))
			return &CachedResponse{StatusCode: *row.ResponseCode, Body: row.ResponseBody}, nil
		}
		return nil, ErrInProgress
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, fmt.Errorf("idempotency.Acquire lookup: %w", err)
	}

	if s.redis != nil {
		ok, rErr := s.redis.SetNX(ctx, redisLockKey(tenantID, endpoint, key), requestHash, 30*time.Second).Result()
		if rErr != nil {
			s.log.Warn("redis lock failed; falling back to postgres", zap.Error(rErr))
		} else if !ok {
			return nil, ErrInProgress
		}
	}

	res := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&Entity{
		TenantID:       tenantID,
		Endpoint:       endpoint,
		IdempotencyKey: key,
		RequestHash:    requestHash,
		Status:         "IN_PROGRESS",
		ExpiresAt:      time.Now().UTC().Add(ttl),
	})
	if res.Error != nil {
		return nil, fmt.Errorf("idempotency.Acquire insert: %w", res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, ErrInProgress
	}
	return nil, nil
}

func (s *HybridStore) Complete(ctx context.Context, tenantID, endpoint, key string, statusCode int, body []byte) error {
	err := store.DB(ctx, s.db).Model(&Entity{}).
		Where("tenant_id = ? AND endpoint = ? AND idempotency_key = ?", tenantID, endpoint, key).
		Updates(map[string]any{
			"status":        "COMPLETED",
			"response_code": statusCode,
			"response_body": body,
		}).Error
	if s.redis != nil {
		_ = s.redis.Del(ctx, redisLockKey(tenantID, endpoint, key)).Err()
	}
	return err
}

func (s *HybridStore) Release(ctx context.Context, tenantID, endpoint, key string) error {
	err := store.DB(ctx, s.db).
		Where("tenant_id = ? AND endpoint = ? AND idempotency_key = ? AND status = ?", tenantID, endpoint, key, "IN_PROGRESS").
		Delete(&Entity{}).Error
	if s.redis != nil {
		_ = s.redis.Del(ctx, redisLockKey(tenantID, endpoint, key)).Err()
	}
	return err
}
