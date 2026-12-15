package store

import (
	"context"
	"fmt"
	"hash/fnv"

	"github.com/ndhaka007/payments/internal/config"
	"gorm.io/gorm"
)

type shardKey struct{}

// ShardRouter maps tenant_id -> PostgreSQL shard using deterministic FNV-1a hashing.
// When only 1 DSN is configured, all tenants route to shard 0 transparently.
type ShardRouter struct {
	shards []*gorm.DB
}

// OpenShards opens connection pools for all configured shard DSNs (or falls back to cfg.DSN).
func OpenShards(cfg config.DatabaseConfig) (*ShardRouter, error) {
	dsns := cfg.ShardDSNs
	if len(dsns) == 0 {
		dsns = []string{cfg.DSN}
	}

	shards := make([]*gorm.DB, 0, len(dsns))
	for i, dsn := range dsns {
		shardCfg := cfg
		shardCfg.DSN = dsn
		db, err := OpenGORM(shardCfg)
		if err != nil {
			return nil, fmt.Errorf("store.OpenShards shard %d: %w", i, err)
		}
		shards = append(shards, db)
	}
	return &ShardRouter{shards: shards}, nil
}

// ShardIndex deterministically maps tenantID to [0, len(shards)-1].
func (r *ShardRouter) ShardIndex(tenantID string) int {
	if len(r.shards) <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(tenantID))
	return int(h.Sum32()) % len(r.shards)
}

// ForTenant returns the *gorm.DB pool owning tenantID.
func (r *ShardRouter) ForTenant(tenantID string) *gorm.DB {
	return r.shards[r.ShardIndex(tenantID)]
}

// Primary returns shard 0 (used as default fallback and health check).
func (r *ShardRouter) Primary() *gorm.DB {
	return r.shards[0]
}

// Count returns the number of active database shards.
func (r *ShardRouter) Count() int {
	return len(r.shards)
}

// Close closes all underlying sql.DB pools.
func (r *ShardRouter) Close() {
	for _, db := range r.shards {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
}

// WithShard attaches the resolved shard *gorm.DB to ctx so TxManager and store.DB
// automatically target that tenant's PostgreSQL shard with zero repo changes.
func WithShard(ctx context.Context, db *gorm.DB) context.Context {
	return context.WithValue(ctx, shardKey{}, db)
}

func shardFromContext(ctx context.Context) (*gorm.DB, bool) {
	db, ok := ctx.Value(shardKey{}).(*gorm.DB)
	return db, ok && db != nil
}
