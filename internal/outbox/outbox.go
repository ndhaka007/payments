package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ndhaka007/payments/internal/store"
	"github.com/ndhaka007/payments/pkg/id"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/ndhaka007/payments/pkg/trace"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Entity is the single unified domain & GORM model for `outbox_events`.
type Entity struct {
	ID            string     `gorm:"column:id;primaryKey"`
	AggregateType string     `gorm:"column:aggregate_type"`
	AggregateID   string     `gorm:"column:aggregate_id"`
	EventType     string     `gorm:"column:event_type"`
	Payload       []byte     `gorm:"column:payload;type:jsonb"`
	Attempts      int        `gorm:"column:attempts"`
	NextRetryAt   time.Time  `gorm:"column:next_retry_at"`
	PublishedAt   *time.Time `gorm:"column:published_at"`
	CreatedAt     time.Time  `gorm:"column:created_at"`
}

func (Entity) TableName() string { return "outbox_events" }

//go:generate mockgen -source=outbox.go -destination=mocks/mock_outbox.go -package=mocks

// Writer inserts an outbox event into the active PostgreSQL transaction.
type Writer interface {
	Enqueue(ctx context.Context, aggregateType, aggregateID, eventType string, payload any) error
}

// GormWriter implements Writer over GORM.
type GormWriter struct {
	db *gorm.DB
}

func NewGormWriter(db *gorm.DB) *GormWriter {
	return &GormWriter{db: db}
}

func (w *GormWriter) Enqueue(ctx context.Context, aggregateType, aggregateID, eventType string, payload any) error {
	// Attach correlation trace_id into the outbox envelope if present in context.
	if tid := trace.FromContext(ctx); tid != "" {
		if m, ok := payload.(map[string]any); ok {
			m["trace_id"] = tid
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("outbox.Enqueue marshal: %w", err)
	}
	return store.DB(ctx, w.db).Create(&Entity{
		ID:            id.NewOutbox(),
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		EventType:     eventType,
		Payload:       raw,
		NextRetryAt:   time.Now().UTC(),
	}).Error
}

// Publisher abstracts the message broker (Kafka in production, mock in unit tests).
type Publisher interface {
	Publish(ctx context.Context, key, eventType, traceID string, payload []byte) error
	Close() error
}

// KafkaPublisher publishes outbox events to an Apache Kafka topic.
type KafkaPublisher struct {
	writer *kafka.Writer
}

func NewKafkaPublisher(brokers []string, topic string) *KafkaPublisher {
	return &KafkaPublisher{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
			Async:        false,
		},
	}
}

func (p *KafkaPublisher) Publish(ctx context.Context, key, eventType, traceID string, payload []byte) error {
	headers := []kafka.Header{
		{Key: "event_type", Value: []byte(eventType)},
	}
	if traceID != "" {
		headers = append(headers, kafka.Header{Key: trace.HeaderKey, Value: []byte(traceID)})
	}
	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:     []byte(key),
		Value:   payload,
		Headers: headers,
	})
}

func (p *KafkaPublisher) Close() error {
	return p.writer.Close()
}

// Relay polls PostgreSQL outbox_events using SELECT ... FOR UPDATE SKIP LOCKED
// and publishes pending events to Kafka with exponential backoff.
type Relay struct {
	db           *gorm.DB
	publisher    Publisher
	pollInterval time.Duration
	batchSize    int
	log          *zap.Logger
}

func NewRelay(db *gorm.DB, publisher Publisher, pollInterval time.Duration, batchSize int) *Relay {
	return &Relay{
		db:           db,
		publisher:    publisher,
		pollInterval: pollInterval,
		batchSize:    batchSize,
		log:          logger.Default().With(zap.String("component", "outbox_relay")),
	}
}

func (r *Relay) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	r.log.Info("outbox relay started",
		zap.Duration("poll_interval", r.pollInterval),
		zap.Int("batch_size", r.batchSize),
	)
	for {
		select {
		case <-ctx.Done():
			r.log.Info("outbox relay stopping")
			return nil
		case <-ticker.C:
			if err := r.processBatch(ctx); err != nil {
				r.log.Error("outbox relay batch failed", zap.Error(err))
			}
		}
	}
}

func (r *Relay) processBatch(ctx context.Context) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var rows []Entity
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("published_at IS NULL AND next_retry_at <= NOW()").
			Order("created_at ASC").
			Limit(r.batchSize).
			Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}

		for _, ev := range rows {
			var envelope struct {
				TraceID string `json:"trace_id"`
			}
			_ = json.Unmarshal(ev.Payload, &envelope)

			if pubErr := r.publisher.Publish(ctx, ev.AggregateID, ev.EventType, envelope.TraceID, ev.Payload); pubErr != nil {
				backoff := time.Duration((1<<min(ev.Attempts, 6))*2) * time.Second
				r.log.Warn("failed to publish outbox event; scheduling retry",
					zap.String("event_id", ev.ID),
					zap.String("event_type", ev.EventType),
					zap.Duration("backoff", backoff),
					zap.Error(pubErr),
				)
				_ = tx.Model(&Entity{}).Where("id = ?", ev.ID).Updates(map[string]any{
					"attempts":      gorm.Expr("attempts + 1"),
					"next_retry_at": time.Now().UTC().Add(backoff),
				}).Error
				continue
			}

			now := time.Now().UTC()
			if err := tx.Model(&Entity{}).Where("id = ?", ev.ID).Update("published_at", &now).Error; err != nil {
				return err
			}
			r.log.Debug("published outbox event to kafka",
				zap.String("event_id", ev.ID),
				zap.String("aggregate_id", ev.AggregateID),
				zap.String("event_type", ev.EventType),
			)
		}
		return nil
	})
}
