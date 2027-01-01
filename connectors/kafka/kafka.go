package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/thehvshah97/msgbridge/core"
	"github.com/twmb/franz-go/pkg/kgo"
)

const commitTimeout = 5 * time.Second

// SourceConfig configures a Kafka Source.
type SourceConfig struct {
	Brokers     []string `json:"brokers"`
	Topic       string   `json:"topic"`
	Group       string   `json:"group,omitempty"`
	StartOffset string   `json:"start_offset,omitempty"` // "earliest" (default) or "latest"
}

// SinkConfig configures a Kafka Sink.
type SinkConfig struct {
	Brokers []string `json:"brokers"`
	Topic   string   `json:"topic"`
}

// consumerClient captures the subset of *kgo.Client used by Source.
// Defining this tiny interface here keeps unit tests fast with no broker required.
type consumerClient interface {
	PollFetches(ctx context.Context) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	Close()
}

// producerClient captures the subset of *kgo.Client used by Sink.
type producerClient interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Close()
}

func parseSourceConfig(raw json.RawMessage) (SourceConfig, error) {
	var cfg SourceConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SourceConfig{}, fmt.Errorf("kafka source config: %w", err)
		}
	}
	if len(cfg.Brokers) == 0 {
		return SourceConfig{}, fmt.Errorf("kafka source config: brokers is required")
	}
	if cfg.Topic == "" {
		return SourceConfig{}, fmt.Errorf("kafka source config: topic is required")
	}
	if cfg.StartOffset == "" {
		cfg.StartOffset = "earliest"
	}
	if cfg.StartOffset != "earliest" && cfg.StartOffset != "latest" {
		return SourceConfig{}, fmt.Errorf("kafka source config: unsupported start_offset %q (use \"earliest\" or \"latest\")", cfg.StartOffset)
	}
	return cfg, nil
}

func parseSinkConfig(raw json.RawMessage) (SinkConfig, error) {
	var cfg SinkConfig
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return SinkConfig{}, fmt.Errorf("kafka sink config: %w", err)
		}
	}
	if len(cfg.Brokers) == 0 {
		return SinkConfig{}, fmt.Errorf("kafka sink config: brokers is required")
	}
	if cfg.Topic == "" {
		return SinkConfig{}, fmt.Errorf("kafka sink config: topic is required")
	}
	return cfg, nil
}

// Source consumes records from a Kafka topic and translates them into core.Message.
// When Group is set, offsets are committed manually only when Ack(nil) is called.
type Source struct {
	client consumerClient
	topic  string
	group  string
	buf    []*kgo.Record
}

// NewSource creates a Kafka Source from raw JSON config.
func NewSource(raw json.RawMessage) (core.Source, error) {
	cfg, err := parseSourceConfig(raw)
	if err != nil {
		return nil, err
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumeTopics(cfg.Topic),
		// Manual commits ensure we only advance offsets after the Sink succeeds.
		kgo.DisableAutoCommit(),
	}
	if cfg.Group != "" {
		opts = append(opts, kgo.ConsumerGroup(cfg.Group))
	}
	if cfg.StartOffset == "latest" {
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	} else {
		opts = append(opts, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka source client: %w", err)
	}

	return &Source{
		client: cl,
		topic:  cfg.Topic,
		group:  cfg.Group,
	}, nil
}

func (s *Source) Read(ctx context.Context) (core.Message, error) {
	for len(s.buf) == 0 {
		if err := ctx.Err(); err != nil {
			return core.Message{}, err
		}

		fetches := s.client.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if errors.Is(fe.Err, context.Canceled) || errors.Is(fe.Err, context.DeadlineExceeded) {
					return core.Message{}, ctx.Err()
				}
			}
			return core.Message{}, fmt.Errorf("kafka poll topic %q: %w", s.topic, errs[0].Err)
		}

		s.buf = fetches.Records()
	}

	rec := s.buf[0]
	s.buf = s.buf[1:]
	return s.recordToMessage(rec), nil
}

func (s *Source) recordToMessage(rec *kgo.Record) core.Message {
	payload := append([]byte(nil), rec.Value...)
	var ack core.AckFunc
	if s.group != "" {
		ack = func(err error) {
			// Skip committing on failure so Kafka redelivers the record later.
			if err != nil {
				return
			}
			// Use a fresh short-lived context so a message already written to the
			// Sink still commits its offset even if the pipeline is shutting down.
			commitCtx, cancel := context.WithTimeout(context.Background(), commitTimeout)
			defer cancel()
			if commitErr := s.client.CommitRecords(commitCtx, rec); commitErr != nil {
				slog.Error("kafka commit offset failed",
					"topic", rec.Topic,
					"partition", rec.Partition,
					"offset", rec.Offset,
					"err", commitErr,
				)
			}
		}
	}

	msg := core.NewMessage("kafka:"+rec.Topic, payload, ack)
	msg.ID = fmt.Sprintf("%s-%d-%d", rec.Topic, rec.Partition, rec.Offset)
	if len(rec.Key) > 0 {
		msg.Key = string(rec.Key)
	}
	if !rec.Timestamp.IsZero() {
		msg.Timestamp = rec.Timestamp.UTC()
	}
	for _, h := range rec.Headers {
		msg.Headers[h.Key] = string(h.Value)
	}
	return msg
}

func (s *Source) Close() error {
	s.client.Close()
	return nil
}

// Sink produces core.Message values to a Kafka topic synchronously.
// It implements core.BatchSink using ProduceSync with multiple records.
type Sink struct {
	client producerClient
	topic  string
}

var _ core.BatchSink = (*Sink)(nil)

// NewSink creates a Kafka Sink from raw JSON config.
func NewSink(raw json.RawMessage) (core.Sink, error) {
	cfg, err := parseSinkConfig(raw)
	if err != nil {
		return nil, err
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DefaultProduceTopic(cfg.Topic),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka sink client: %w", err)
	}

	return &Sink{
		client: cl,
		topic:  cfg.Topic,
	}, nil
}

func (s *Sink) Write(ctx context.Context, msg core.Message) error {
	rec := messageToRecord(s.topic, msg)
	if err := s.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("kafka produce topic %q: %w", s.topic, err)
	}
	return nil
}

// WriteBatch produces all msgs in a single ProduceSync call and reports any
// per-record failures via *core.BatchError.
func (s *Sink) WriteBatch(ctx context.Context, msgs []core.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	recs := make([]*kgo.Record, len(msgs))
	for i, msg := range msgs {
		recs[i] = messageToRecord(s.topic, msg)
	}
	results := s.client.ProduceSync(ctx, recs...)
	batchErrs := make(map[int]error)
	for i, res := range results {
		if res.Err != nil {
			batchErrs[i] = fmt.Errorf("kafka produce topic %q: %w", s.topic, res.Err)
		}
	}
	if len(batchErrs) == 0 {
		return nil
	}
	return &core.BatchError{Errors: batchErrs}
}

func messageToRecord(topic string, msg core.Message) *kgo.Record {
	rec := &kgo.Record{
		Topic: topic,
		Value: append([]byte(nil), msg.Payload...),
	}
	if msg.Key != "" {
		rec.Key = []byte(msg.Key)
	}
	if len(msg.Headers) > 0 {
		rec.Headers = make([]kgo.RecordHeader, 0, len(msg.Headers))
		for k, v := range msg.Headers {
			rec.Headers = append(rec.Headers, kgo.RecordHeader{
				Key:   k,
				Value: []byte(v),
			})
		}
	}
	return rec
}

func (s *Sink) Close() error {
	s.client.Close()
	return nil
}
