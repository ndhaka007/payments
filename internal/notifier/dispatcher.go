package notifier

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/ndhaka007/payments/internal/webhook"
	"github.com/ndhaka007/payments/pkg/logger"
	"github.com/ndhaka007/payments/pkg/trace"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// Dispatcher consumes payment lifecycle events from Kafka and delivers HMAC-SHA256 signed
// outbound webhooks to merchants with exponential backoff retries and a Kafka DLQ.
type Dispatcher struct {
	reader      *kafka.Reader
	dlqWriter   *kafka.Writer
	httpClient  *http.Client
	targetURL   string
	hmacSecret  string
	maxRetries  int
	log         *zap.Logger
}

func NewDispatcher(brokers []string, topic, dlqTopic, groupID, targetURL, hmacSecret string, maxRetries int) *Dispatcher {
	if maxRetries <= 0 {
		maxRetries = 3
	}
	return &Dispatcher{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers: brokers,
			Topic:   topic,
			GroupID: groupID,
		}),
		dlqWriter: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    dlqTopic,
			Balancer: &kafka.Hash{},
		},
		httpClient: &http.Client{Timeout: 5 * time.Second},
		targetURL:  targetURL,
		hmacSecret: hmacSecret,
		maxRetries: maxRetries,
		log:        logger.Default().With(zap.String("component", "merchant_notifier")),
	}
}

func (d *Dispatcher) Close() {
	_ = d.reader.Close()
	_ = d.dlqWriter.Close()
}

// Run consumes Kafka events until ctx is canceled.
func (d *Dispatcher) Run(ctx context.Context) error {
	if d.targetURL == "" {
		d.log.Info("merchant webhook notifier disabled (no merchant_webhook_url configured)")
		<-ctx.Done()
		return nil
	}
	d.log.Info("merchant webhook notifier started", zap.String("target_url", d.targetURL))

	for {
		msg, err := d.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			d.log.Warn("kafka fetch error", zap.Error(err))
			time.Sleep(time.Second)
			continue
		}

		eventType, traceID := extractHeaders(msg.Headers)
		if err := d.deliverWithRetry(ctx, eventType, traceID, msg.Value); err != nil {
			d.log.Error("webhook delivery exhausted retries; routing to DLQ",
				zap.String("event_type", eventType),
				zap.String("trace_id", traceID),
				zap.Error(err),
			)
			_ = d.dlqWriter.WriteMessages(ctx, kafka.Message{
				Key:     msg.Key,
				Value:   msg.Value,
				Headers: append(msg.Headers, kafka.Header{Key: "dlq_reason", Value: []byte(err.Error())}),
			})
		}

		_ = d.reader.CommitMessages(ctx, msg)
	}
}

func (d *Dispatcher) deliverWithRetry(ctx context.Context, eventType, traceID string, payload []byte) error {
	var lastErr error
	for attempt := 0; attempt < d.maxRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<attempt) * 500 * time.Millisecond
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.targetURL, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Event-Type", eventType)
		req.Header.Set("X-Signature", webhook.Sign(d.hmacSecret, time.Now().UTC(), payload))
		if traceID != "" {
			req.Header.Set(trace.HeaderKey, traceID)
		}

		resp, err := d.httpClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		_ = resp.Body.Close()

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			d.log.Info("delivered signed merchant webhook",
				zap.String("event_type", eventType),
				zap.String("trace_id", traceID),
				zap.Int("status", resp.StatusCode),
			)
			return nil
		}
		lastErr = fmt.Errorf("merchant endpoint returned HTTP %d", resp.StatusCode)
	}
	return lastErr
}

func extractHeaders(headers []kafka.Header) (eventType, traceID string) {
	for _, h := range headers {
		switch h.Key {
		case "event_type":
			eventType = string(h.Value)
		case trace.HeaderKey:
			traceID = string(h.Value)
		}
	}
	return eventType, traceID
}
