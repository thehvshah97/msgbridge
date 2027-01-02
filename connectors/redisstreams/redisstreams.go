package redisstreams

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/thehvshah97/msgbridge/core"
)

const (
	defaultAddr     = "localhost:6379"
	defaultConsumer = "msgbridge"
	defaultCount    = int64(10)
	defaultBlock    = 2 * time.Second
	ackTimeout      = 5 * time.Second
)

// SourceConfig configures a Redis Streams Source.
type SourceConfig struct {
	Addr     string        `json:"addr,omitempty"`
	Password string        `json:"password,omitempty"`
	DB       int           `json:"db,omitempty"`
	Stream   string        `json:"stream"`
	Group    string        `json:"group,omitempty"`
	Consumer string        `json:"consumer,omitempty"`
	StartID  string        `json:"start_id,omitempty"` // default ">" with group, "0" without group
	Count    int64         `json:"count,omitempty"`
	Block    core.Duration `json:"block,omitempty"`
}

// SinkConfig configures a Redis Streams Sink.
type SinkConfig struct {
	Addr     string `json:"addr,omitempty"`
	Password string `json:"password,omitempty"`
	DB       int    `json:"db,omitempty"`
	Stream   string `json:"stream"`
	MaxLen   int64  `json:"max_len,omitempty"` // approximate trim when > 0
}

type clientAPI interface {
	XGroupCreateMkStream(ctx context.Context, stream, group, start string) *redis.StatusCmd
	XReadGroup(ctx context.Context, a *redis.XReadGroupArgs) *redis.XStreamSliceCmd
	XRead(ctx context.Context, a *redis.XReadArgs) *redis.XStreamSliceCmd
	XAck(ctx context.Context, stream, group string, ids ...string) *redis.IntCmd
	XAdd(ctx context.Context, a *redis.XAddArgs) *redis.StringCmd
	Pipeline() redis.Pipeliner
	Close() error
}

func parseSourceConfig(raw json.RawMessage) (SourceConfig, error) {
	var cfg SourceConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SourceConfig{}, fmt.Errorf("redis source config: %w", err)
		}
	}
	if cfg.Stream == "" {
		return SourceConfig{}, fmt.Errorf("redis source config: stream is required")
	}
	if cfg.Addr == "" {
		cfg.Addr = defaultAddr
	}
	if cfg.Consumer == "" {
		cfg.Consumer = defaultConsumer
	}
	if cfg.StartID == "" {
		if cfg.Group != "" {
			cfg.StartID = ">"
		} else {
			cfg.StartID = "0"
		}
	}
	if cfg.Count <= 0 {
		cfg.Count = defaultCount
	}
	if cfg.Block <= 0 {
		cfg.Block = core.Duration(defaultBlock)
	}
	return cfg, nil
}

func parseSinkConfig(raw json.RawMessage) (SinkConfig, error) {
	var cfg SinkConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SinkConfig{}, fmt.Errorf("redis sink config: %w", err)
		}
	}
	if cfg.Stream == "" {
		return SinkConfig{}, fmt.Errorf("redis sink config: stream is required")
	}
	if cfg.Addr == "" {
		cfg.Addr = defaultAddr
	}
	if cfg.MaxLen < 0 {
		return SinkConfig{}, fmt.Errorf("redis sink config: max_len must be >= 0")
	}
	return cfg, nil
}

// Source reads messages from a Redis Stream.
// When Group is set, entries are acknowledged with XAck only on Ack(nil).
type Source struct {
	client   clientAPI
	stream   string
	group    string
	consumer string
	lastID   string
	count    int64
	block    time.Duration
	buf      []redis.XMessage
}

// NewSource creates a Redis Streams Source from raw JSON config.
func NewSource(raw json.RawMessage) (core.Source, error) {
	cfg, err := parseSourceConfig(raw)
	if err != nil {
		return nil, err
	}

	cl := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})

	if cfg.Group != "" {
		ctx, cancel := context.WithTimeout(context.Background(), ackTimeout)
		defer cancel()
		err := cl.XGroupCreateMkStream(ctx, cfg.Stream, cfg.Group, "0").Err()
		if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
			_ = cl.Close()
			return nil, fmt.Errorf("redis create consumer group %q on %q: %w", cfg.Group, cfg.Stream, err)
		}
	}

	return &Source{
		client:   cl,
		stream:   cfg.Stream,
		group:    cfg.Group,
		consumer: cfg.Consumer,
		lastID:   cfg.StartID,
		count:    cfg.Count,
		block:    cfg.Block.Duration(),
	}, nil
}

func (s *Source) Read(ctx context.Context) (core.Message, error) {
	for len(s.buf) == 0 {
		if err := ctx.Err(); err != nil {
			return core.Message{}, err
		}

		var (
			streams []redis.XStream
			err     error
		)
		if s.group != "" {
			streams, err = s.client.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group:    s.group,
				Consumer: s.consumer,
				Streams:  []string{s.stream, s.lastID},
				Count:    s.count,
				Block:    s.block,
			}).Result()
		} else {
			streams, err = s.client.XRead(ctx, &redis.XReadArgs{
				Streams: []string{s.stream, s.lastID},
				Count:   s.count,
				Block:   s.block,
			}).Result()
		}

		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				return core.Message{}, ctx.Err()
			}
			return core.Message{}, fmt.Errorf("redis read stream %q: %w", s.stream, err)
		}

		for _, st := range streams {
			s.buf = append(s.buf, st.Messages...)
		}
	}

	raw := s.buf[0]
	s.buf = s.buf[1:]
	if s.group == "" {
		s.lastID = raw.ID
	}
	return s.xmessageToMessage(raw), nil
}

func (s *Source) xmessageToMessage(raw redis.XMessage) core.Message {
	var ack core.AckFunc
	if s.group != "" {
		entryID := raw.ID
		ack = func(err error) {
			if err != nil {
				return
			}
			ackCtx, cancel := context.WithTimeout(context.Background(), ackTimeout)
			defer cancel()
			if ackErr := s.client.XAck(ackCtx, s.stream, s.group, entryID).Err(); ackErr != nil {
				slog.Error("redis xack failed",
					"stream", s.stream,
					"group", s.group,
					"entry_id", entryID,
					"err", ackErr,
				)
			}
		}
	}

	var payload []byte
	if p, ok := raw.Values["payload"]; ok {
		payload = []byte(fmt.Sprint(p))
	} else if b, err := json.Marshal(raw.Values); err == nil {
		payload = b
	}

	msg := core.NewMessage("redis:"+s.stream, payload, ack)
	msg.ID = raw.ID
	if k, ok := raw.Values["key"]; ok {
		msg.Key = fmt.Sprint(k)
	}
	if ts, ok := raw.Values["timestamp"]; ok {
		if parsed, err := time.Parse(time.RFC3339Nano, fmt.Sprint(ts)); err == nil {
			msg.Timestamp = parsed.UTC()
		}
	}
	if h, ok := raw.Values["headers"]; ok {
		var headers map[string]string
		if err := json.Unmarshal([]byte(fmt.Sprint(h)), &headers); err == nil {
			msg.Headers = headers
		}
	}
	return msg
}

func (s *Source) Close() error {
	return s.client.Close()
}

// Sink appends messages to a Redis Stream via XAdd.
type Sink struct {
	client clientAPI
	stream string
	maxLen int64
}

var _ core.BatchSink = (*Sink)(nil)

// NewSink creates a Redis Streams Sink from raw JSON config.
func NewSink(raw json.RawMessage) (core.Sink, error) {
	cfg, err := parseSinkConfig(raw)
	if err != nil {
		return nil, err
	}

	cl := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})

	return &Sink{
		client: cl,
		stream: cfg.Stream,
		maxLen: cfg.MaxLen,
	}, nil
}

func (s *Sink) messageToArgs(msg core.Message) *redis.XAddArgs {
	values := map[string]any{
		"payload":   string(msg.Payload),
		"timestamp": msg.Timestamp.UTC().Format(time.RFC3339Nano),
	}
	if msg.ID != "" {
		values["id"] = msg.ID
	}
	if msg.Key != "" {
		values["key"] = msg.Key
	}
	if msg.Source != "" {
		values["source"] = msg.Source
	}
	if len(msg.Headers) > 0 {
		if hb, err := json.Marshal(msg.Headers); err == nil {
			values["headers"] = string(hb)
		}
	}

	args := &redis.XAddArgs{
		Stream: s.stream,
		Values: values,
	}
	if s.maxLen > 0 {
		args.MaxLen = s.maxLen
		args.Approx = true
	}
	return args
}

func (s *Sink) Write(ctx context.Context, msg core.Message) error {
	if err := s.client.XAdd(ctx, s.messageToArgs(msg)).Err(); err != nil {
		return fmt.Errorf("redis xadd stream %q: %w", s.stream, err)
	}
	return nil
}

// WriteBatch pipelines all XAdd commands in a single round-trip and reports
// per-message errors via *core.BatchError.
func (s *Sink) WriteBatch(ctx context.Context, msgs []core.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	pipe := s.client.Pipeline()
	cmds := make([]*redis.StringCmd, len(msgs))
	for i, msg := range msgs {
		cmds[i] = pipe.XAdd(ctx, s.messageToArgs(msg))
	}
	_, _ = pipe.Exec(ctx)

	batchErrs := make(map[int]error)
	for i, cmd := range cmds {
		if err := cmd.Err(); err != nil {
			batchErrs[i] = fmt.Errorf("redis xadd stream %q: %w", s.stream, err)
		}
	}
	if len(batchErrs) == 0 {
		return nil
	}
	return &core.BatchError{Errors: batchErrs}
}

func (s *Sink) Close() error {
	return s.client.Close()
}
