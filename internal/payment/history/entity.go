package history

import "time"

// Entity is the single unified domain & GORM model for `payment_status_history`.
type Entity struct {
	ID         string    `gorm:"column:id;primaryKey"`
	PaymentID  string    `gorm:"column:payment_id"`
	FromStatus *string   `gorm:"column:from_status"`
	ToStatus   string    `gorm:"column:to_status"`
	Reason     string    `gorm:"column:reason"`
	CreatedAt  time.Time `gorm:"column:created_at"`
}

func (Entity) TableName() string { return "payment_status_history" }
