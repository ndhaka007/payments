package account

import (
	"fmt"
	"hash/fnv"
)

// DefaultSystemShards defines how many striped sub-accounts are used for high-contention
// system accounts (e.g. fees:revenue, rail:*:settlement) to avoid PostgreSQL FOR UPDATE bottlenecks.
const DefaultSystemShards = 8

// StripedCode deterministically maps a base system account code (e.g. "fees:revenue:USD")
// to a shard sub-account (e.g. "fees:revenue:USD:shard_03") using FNV-1a hashing on shardKey.
// Concurrent payments lock different balance rows instead of serializing on one hot row.
func StripedCode(baseCode, shardKey string, numShards int) string {
	if numShards <= 1 {
		return baseCode
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(shardKey))
	shard := int(h.Sum32()) % numShards
	return fmt.Sprintf("%s:shard_%02d", baseCode, shard)
}
