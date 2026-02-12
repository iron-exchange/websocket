package config

import (
	"context"

	"github.com/gogf/gf/v2/frame/g"
)

// Kafka holds runtime configuration for the Kafka consumer.
type Kafka struct {
	// Brokers is the bootstrap server list, e.g. ["localhost:9092"].
	Brokers []string `json:"brokers" yaml:"brokers"`
	// Topic to subscribe and push to websocket clients.
	Topic string `json:"topic" yaml:"topic"`
	// GroupID for consumer group coordination.
	GroupID string `json:"groupID" yaml:"groupID"`
	// StartOldest controls offset reset; true means start from earliest when no committed offset exists.
	StartOldest bool `json:"startOldest" yaml:"startOldest"`
	// SASL is optional SASL/SCRAM or PLAIN auth config.
	SASL SASL `json:"sasl" yaml:"sasl"`
	// TLS enables TLS connection without SASL.
	TLS bool `json:"tls" yaml:"tls"`
}

// SASL authentication configuration.
type SASL struct {
	Enable    bool   `json:"enable" yaml:"enable"`
	Mechanism string `json:"mechanism" yaml:"mechanism"`
	Username  string `json:"username" yaml:"username"`
	Password  string `json:"password" yaml:"password"`
}

// Websocket holds websocket endpoint configuration.
type Websocket struct {
	Path string `json:"path" yaml:"path"`
}

// App bundles all app-level configuration sections.
type App struct {
	Kafka     Kafka     `json:"kafka" yaml:"kafka"`
	Websocket Websocket `json:"websocket" yaml:"websocket"`
}

// Load reads config from GoFrame config files with sensible defaults.
func Load(ctx context.Context) App {
	cfg := App{
		Websocket: Websocket{Path: "/ws"},
	}

	_ = g.Cfg().MustGet(ctx, "kafka").Scan(&cfg.Kafka)
	_ = g.Cfg().MustGet(ctx, "websocket").Scan(&cfg.Websocket)

	return cfg
}
