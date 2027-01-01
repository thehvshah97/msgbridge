package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/thehvshah97/msgbridge/core"
)

const (
	defaultPrefetch = 10
	keyHeader       = "x-msgbridge-key"
)

// SourceConfig configures a RabbitMQ Source.
type SourceConfig struct {
	URL          string `json:"url"`
	Queue        string `json:"queue"`
	DeclareQueue bool   `json:"declare_queue,omitempty"`
	Durable      *bool  `json:"durable,omitempty"`
	Prefetch     int    `json:"prefetch,omitempty"`
}

// SinkConfig configures a RabbitMQ Sink.
type SinkConfig struct {
	URL          string `json:"url"`
	Exchange     string `json:"exchange,omitempty"`
	RoutingKey   string `json:"routing_key"`
	DeclareQueue bool   `json:"declare_queue,omitempty"`
	Durable      *bool  `json:"durable,omitempty"`
	Persistent   *bool  `json:"persistent,omitempty"`
}

type publisherAPI interface {
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
	Close() error
}

func boolDefault(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

func parseSourceConfig(raw json.RawMessage) (SourceConfig, error) {
	var cfg SourceConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SourceConfig{}, fmt.Errorf("rabbitmq source config: %w", err)
		}
	}
	if cfg.URL == "" {
		return SourceConfig{}, fmt.Errorf("rabbitmq source config: url is required")
	}
	if cfg.Queue == "" {
		return SourceConfig{}, fmt.Errorf("rabbitmq source config: queue is required")
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = defaultPrefetch
	}
	return cfg, nil
}

func parseSinkConfig(raw json.RawMessage) (SinkConfig, error) {
	var cfg SinkConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SinkConfig{}, fmt.Errorf("rabbitmq sink config: %w", err)
		}
	}
	if cfg.URL == "" {
		return SinkConfig{}, fmt.Errorf("rabbitmq sink config: url is required")
	}
	if cfg.RoutingKey == "" {
		return SinkConfig{}, fmt.Errorf("rabbitmq sink config: routing_key is required")
	}
	return cfg, nil
}

// Source consumes messages from a RabbitMQ queue with manual Ack/Nack propagation.
type Source struct {
	conn       *amqp.Connection
	ch         *amqp.Channel
	queue      string
	deliveries <-chan amqp.Delivery
}

// NewSource creates a RabbitMQ Source from raw JSON config.
func NewSource(raw json.RawMessage) (core.Source, error) {
	cfg, err := parseSourceConfig(raw)
	if err != nil {
		return nil, err
	}

	conn, err := amqp.Dial(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("rabbitmq dial: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq channel: %w", err)
	}

	if cfg.DeclareQueue {
		if _, err := ch.QueueDeclare(cfg.Queue, boolDefault(cfg.Durable, true), false, false, false, nil); err != nil {
			_ = ch.Close()
			_ = conn.Close()
			return nil, fmt.Errorf("rabbitmq declare queue %q: %w", cfg.Queue, err)
		}
	}

	if err := ch.Qos(cfg.Prefetch, 0, false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq qos: %w", err)
	}

	deliveries, err := ch.Consume(cfg.Queue, "", false, false, false, false, nil)
	if err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq consume %q: %w", cfg.Queue, err)
	}

	return &Source{
		conn:       conn,
		ch:         ch,
		queue:      cfg.Queue,
		deliveries: deliveries,
	}, nil
}

func (s *Source) Read(ctx context.Context) (core.Message, error) {
	select {
	case <-ctx.Done():
		return core.Message{}, ctx.Err()
	case d, ok := <-s.deliveries:
		if !ok {
			return core.Message{}, fmt.Errorf("rabbitmq queue %q delivery channel closed", s.queue)
		}
		return deliveryToMessage(s.queue, d), nil
	}
}

func deliveryToMessage(queue string, d amqp.Delivery) core.Message {
	ack := func(err error) {
		if d.Acknowledger == nil {
			return
		}
		if err != nil {
			if nackErr := d.Nack(false, true); nackErr != nil {
				slog.Error("rabbitmq nack failed", "queue", queue, "message_id", d.MessageId, "err", nackErr)
			}
			return
		}
		if ackErr := d.Ack(false); ackErr != nil {
			slog.Error("rabbitmq ack failed", "queue", queue, "message_id", d.MessageId, "err", ackErr)
		}
	}

	msg := core.NewMessage("rabbitmq:"+queue, append([]byte(nil), d.Body...), ack)
	msg.ID = d.MessageId
	if !d.Timestamp.IsZero() {
		msg.Timestamp = d.Timestamp.UTC()
	}
	for k, v := range d.Headers {
		if k == keyHeader {
			msg.Key = fmt.Sprint(v)
			continue
		}
		msg.Headers[k] = fmt.Sprint(v)
	}
	return msg
}

func (s *Source) Close() error {
	if s.ch != nil {
		_ = s.ch.Close()
	}
	if s.conn != nil {
		return s.conn.Close()
	}
	return nil
}

// Sink publishes core.Message values to a RabbitMQ exchange/routing key.
type Sink struct {
	conn       *amqp.Connection
	ch         publisherAPI
	exchange   string
	routingKey string
	persistent bool
}

// NewSink creates a RabbitMQ Sink from raw JSON config.
func NewSink(raw json.RawMessage) (core.Sink, error) {
	cfg, err := parseSinkConfig(raw)
	if err != nil {
		return nil, err
	}

	conn, err := amqp.Dial(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("rabbitmq dial: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq channel: %w", err)
	}

	if cfg.DeclareQueue && cfg.Exchange == "" {
		if _, err := ch.QueueDeclare(cfg.RoutingKey, boolDefault(cfg.Durable, true), false, false, false, nil); err != nil {
			_ = ch.Close()
			_ = conn.Close()
			return nil, fmt.Errorf("rabbitmq declare queue %q: %w", cfg.RoutingKey, err)
		}
	}

	return &Sink{
		conn:       conn,
		ch:         ch,
		exchange:   cfg.Exchange,
		routingKey: cfg.RoutingKey,
		persistent: boolDefault(cfg.Persistent, true),
	}, nil
}

func (s *Sink) Write(ctx context.Context, msg core.Message) error {
	pub := messageToPublishing(msg, s.persistent)
	if err := s.ch.PublishWithContext(ctx, s.exchange, s.routingKey, false, false, pub); err != nil {
		return fmt.Errorf("rabbitmq publish %q/%q: %w", s.exchange, s.routingKey, err)
	}
	return nil
}

func messageToPublishing(msg core.Message, persistent bool) amqp.Publishing {
	headers := amqp.Table{}
	for k, v := range msg.Headers {
		headers[k] = v
	}
	if msg.Key != "" {
		headers[keyHeader] = msg.Key
	}
	mode := amqp.Transient
	if persistent {
		mode = amqp.Persistent
	}
	ts := msg.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	return amqp.Publishing{
		MessageId:    msg.ID,
		Timestamp:    ts.UTC(),
		DeliveryMode: mode,
		Headers:      headers,
		Body:         append([]byte(nil), msg.Payload...),
	}
}

func (s *Sink) Close() error {
	if s.ch != nil {
		_ = s.ch.Close()
	}
	if s.conn != nil {
		return s.conn.Close()
	}
	return nil
}
