package kafka

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"github.com/gogf/gf/v2/os/glog"
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"

	"websocket/internal/config"
)

// Consumer bridges Kafka messages to a handler.
type Consumer struct {
	cfg    config.Kafka
	reader *kafka.Reader
}

// NewConsumer builds a kafka reader from config.
func NewConsumer(ctx context.Context, cfg config.Kafka) (*Consumer, error) {
	dialer := &kafka.Dialer{
		Timeout:   10 * time.Second,
		DualStack: true,
	}

	if cfg.SASL.Enable {
		dialer.SASLMechanism = plain.Mechanism{
			Username: cfg.SASL.Username,
			Password: cfg.SASL.Password,
		}
	}
	if cfg.TLS {
		dialer.TLS = &tls.Config{}
	}

	if len(cfg.Brokers) == 0 || cfg.Topic == "" || cfg.GroupID == "" {
		return nil, fmt.Errorf("kafka config incomplete: brokers/topic/groupID required")
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:         cfg.Brokers,
		GroupID:         cfg.GroupID,
		Topic:           cfg.Topic,
		MinBytes:        10e3, // 10KB
		MaxBytes:        10e6, // 10MB
		StartOffset:     startOffset(cfg.StartOldest),
		ReadLagInterval: -1,
		Dialer:          dialer,
	})

	return &Consumer{cfg: cfg, reader: reader}, nil
}

func startOffset(startOldest bool) int64 {
	if startOldest {
		return kafka.FirstOffset
	}
	return kafka.LastOffset
}

// Run consumes in a loop and sends raw message value to handler.
func (c *Consumer) Run(ctx context.Context, handle func([]byte)) error {
	defer c.reader.Close()
	for {
		m, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			glog.Warningf(ctx, "kafka read error: %v", err)
			time.Sleep(time.Second)
			continue
		}
		handle(m.Value)
	}
}
