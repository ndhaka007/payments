package types

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"math/big"
)

// BigInt wraps *big.Int so domain Entities can map directly to PostgreSQL NUMERIC(38, 0)
// columns in GORM without needing separate *Row persistence structs.
type BigInt struct {
	*big.Int
}

func NewBigInt(v int64) BigInt {
	return BigInt{Int: big.NewInt(v)}
}

func FromBigInt(v *big.Int) BigInt {
	if v == nil {
		return BigInt{Int: big.NewInt(0)}
	}
	return BigInt{Int: new(big.Int).Set(v)}
}

func (b BigInt) Value() (driver.Value, error) {
	if b.Int == nil {
		return "0", nil
	}
	return b.Int.String(), nil
}

func (b *BigInt) Scan(src any) error {
	if src == nil {
		b.Int = big.NewInt(0)
		return nil
	}
	var s string
	switch v := src.(type) {
	case string:
		s = v
	case []byte:
		s = string(v)
	case int64:
		b.Int = big.NewInt(v)
		return nil
	default:
		return fmt.Errorf("types.BigInt: unsupported scan type %T", src)
	}
	val, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return fmt.Errorf("types.BigInt: invalid numeric %q", s)
	}
	b.Int = val
	return nil
}

func (b BigInt) MarshalJSON() ([]byte, error) {
	if b.Int == nil {
		return []byte(`"0"`), nil
	}
	return json.Marshal(b.Int.String())
}

// JSONMap maps map[string]any directly to PostgreSQL JSONB columns in GORM.
type JSONMap map[string]any

func (m JSONMap) Value() (driver.Value, error) {
	if m == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(m)
}

func (m *JSONMap) Scan(src any) error {
	if src == nil {
		*m = JSONMap{}
		return nil
	}
	var raw []byte
	switch v := src.(type) {
	case []byte:
		raw = v
	case string:
		raw = []byte(v)
	default:
		return fmt.Errorf("types.JSONMap: unsupported scan type %T", src)
	}
	if len(raw) == 0 {
		*m = JSONMap{}
		return nil
	}
	return json.Unmarshal(raw, m)
}

// JSONValue[T] maps any Go struct directly to a PostgreSQL JSONB column in GORM.
type JSONValue[T any] struct {
	Data T
}

func (j JSONValue[T]) Value() (driver.Value, error) {
	return json.Marshal(j.Data)
}

func (j *JSONValue[T]) Scan(src any) error {
	if src == nil {
		var zero T
		j.Data = zero
		return nil
	}
	var raw []byte
	switch v := src.(type) {
	case []byte:
		raw = v
	case string:
		raw = []byte(v)
	default:
		return fmt.Errorf("types.JSONValue: unsupported scan type %T", src)
	}
	return json.Unmarshal(raw, &j.Data)
}
