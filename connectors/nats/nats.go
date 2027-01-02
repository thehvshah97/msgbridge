package natsconn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go"
	"github.com/thehvshah97/msgbridge/core"
)

const (
	keyHeader = "X-Msgbridge-Key"
	idHeader  = "X-Msgbridge-Id"
)

// SourceConfig configures a NATS Source (core NATS or optional JetStream).
type SourceConfig struct {
	URL        string `json:"url"`
	Subject    string `json:"subject"`
	QueueGroup string `json:"queue_group,omitempty"`
	JetStream  bool   `json:"jetstream,omitempty"`
	Stream     string `json:"stream,omitempty"`
	Durable    string `json:"durable,omitempty"`
}

// SinkConfig configures a NATS Sink (core NATS or optional JetStream).
type SinkConfig struct {
	URL       string `json:"url"`
	Subject   string `json:"subject"`
	JetStream bool   `json:"jetstream,omitempty"`
}

type subAPI interface {
	NextMsgWithContext(ctx context.Context) (*nats.Msg, error)
	Unsubscribe() error
}

type pubAPI interface {
	PublishMsg(m *nats.Msg) error
	Flush() error
	Close()
}

type jsPubAPI interface {
	PublishMsg(m *nats.Msg, opts ...nats.PubOpt) (*nats.PubAck, error)
}

func parseSourceConfig(raw json.RawMessage) (SourceConfig, error) {
	var cfg SourceConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SourceConfig{}, fmt.Errorf("nats source config: %w", err)
		}
	}
	if cfg.URL == "" {
		return SourceConfig{}, fmt.Errorf("nats source config: url is required")
	}
	if cfg.Subject == "" {
		return SourceConfig{}, fmt.Errorf("nats source config: subject is required")
	}
	return cfg, nil
}

func parseSinkConfig(raw json.RawMessage) (SinkConfig, error) {
	var cfg SinkConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SinkConfig{}, fmt.Errorf("nats sink config: %w", err)
		}
	}
	if cfg.URL == "" {
		return SinkConfig{}, fmt.Errorf("nats sink config: url is required")
	}
	if cfg.Subject == "" {
		return SinkConfig{}, fmt.Errorf("nats sink config: subject is required")
	}
	return cfg, nil
}

// Source subscribes synchronously to a NATS subject or JetStream consumer.
// In JetStream mode, messages are manually Ack'd on nil and Nak'd on error.
type Source struct {
	conn      *nats.Conn
	sub       subAPI
	subject   string
	jetStream bool
}

// NewSource creates a NATS Source from raw JSON config.
func NewSource(raw json.RawMessage) (core.Source, error) {
	cfg, err := parseSourceConfig(raw)
	if err != nil {
		return nil, err
	}

	conn, err := nats.Connect(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("nats connect %q: %w", cfg.URL, err)
	}

	var sub *nats.Subscription
	if cfg.JetStream {
		js, err := conn.JetStream()
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("nats jetstream context: %w", err)
		}
		opts := []nats.SubOpt{nats.ManualAck()}
		if cfg.Stream != "" {
			opts = append(opts, nats.BindStream(cfg.Stream))
		}
		if cfg.Durable != "" {
			opts = append(opts, nats.Durable(cfg.Durable))
		}
		if cfg.QueueGroup != "" {
			sub, err = js.QueueSubscribeSync(cfg.Subject, cfg.QueueGroup, opts...)
		} else {
			sub, err = js.SubscribeSync(cfg.Subject, opts...)
		}
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("nats jetstream subscribe %q: %w", cfg.Subject, err)
		}
	} else {
		if cfg.QueueGroup != "" {
			sub, err = conn.QueueSubscribeSync(cfg.Subject, cfg.QueueGroup)
		} else {
			sub, err = conn.SubscribeSync(cfg.Subject)
		}
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("nats subscribe %q: %w", cfg.Subject, err)
		}
	}

	return &Source{
		conn:      conn,
		sub:       sub,
		subject:   cfg.Subject,
		jetStream: cfg.JetStream,
	}, nil
}

func (s *Source) Read(ctx context.Context) (core.Message, error) {
	nm, err := s.sub.NextMsgWithContext(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			return core.Message{}, ctx.Err()
		}
		return core.Message{}, fmt.Errorf("nats read %q: %w", s.subject, err)
	}
	return s.natsToMessage(nm), nil
}

func (s *Source) natsToMessage(nm *nats.Msg) core.Message {
	var ack core.AckFunc
	if s.jetStream && nm.Reply != "" {
		ack = func(err error) {
			if err != nil {
				if nakErr := nm.Nak(); nakErr != nil {
					slog.Error("nats jetstream nak failed", "subject", s.subject, "err", nakErr)
				}
				return
			}
			if ackErr := nm.Ack(); ackErr != nil {
				slog.Error("nats jetstream ack failed", "subject", s.subject, "err", ackErr)
			}
		}
	}
	return natsToMessageWithAck(nm, ack)
}

func natsToMessageWithAck(nm *nats.Msg, ack core.AckFunc) core.Message {
	msg := core.NewMessage("nats:"+nm.Subject, append([]byte(nil), nm.Data...), ack)
	for k := range nm.Header {
		v := nm.Header.Get(k)
		switch k {
		case keyHeader:
			msg.Key = v
		case idHeader:
			msg.ID = v
		default:
			msg.Headers[k] = v
		}
	}
	return msg
}

func (s *Source) Close() error {
	if s.sub != nil {
		_ = s.sub.Unsubscribe()
	}
	if s.conn != nil {
		s.conn.Close()
	}
	return nil
}

// Sink publishes core.Message values to a NATS subject or JetStream stream.
type Sink struct {
	conn    pubAPI
	js      jsPubAPI
	subject string
}

// NewSink creates a NATS Sink from raw JSON config.
func NewSink(raw json.RawMessage) (core.Sink, error) {
	cfg, err := parseSinkConfig(raw)
	if err != nil {
		return nil, err
	}

	conn, err := nats.Connect(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("nats connect %q: %w", cfg.URL, err)
	}

	var js jsPubAPI
	if cfg.JetStream {
		jsCtx, err := conn.JetStream()
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("nats jetstream context: %w", err)
		}
		js = jsCtx
	}

	return &Sink{
		conn:    conn,
		js:      js,
		subject: cfg.Subject,
	}, nil
}

func (s *Sink) Write(_ context.Context, msg core.Message) error {
	nm := messageToNATS(s.subject, msg)
	if s.js != nil {
		if _, err := s.js.PublishMsg(nm); err != nil {
			return fmt.Errorf("nats jetstream publish %q: %w", s.subject, err)
		}
		return nil
	}
	if err := s.conn.PublishMsg(nm); err != nil {
		return fmt.Errorf("nats publish %q: %w", s.subject, err)
	}
	return nil
}

func messageToNATS(subject string, msg core.Message) *nats.Msg {
	nm := &nats.Msg{
		Subject: subject,
		Header:  nats.Header{},
		Data:    append([]byte(nil), msg.Payload...),
	}
	for k, v := range msg.Headers {
		nm.Header.Set(k, v)
	}
	if msg.Key != "" {
		nm.Header.Set(keyHeader, msg.Key)
	}
	if msg.ID != "" {
		nm.Header.Set(idHeader, msg.ID)
	}
	return nm
}

func (s *Sink) Close() error {
	if s.conn != nil {
		_ = s.conn.Flush()
		s.conn.Close()
	}
	return nil
}
