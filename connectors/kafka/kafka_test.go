package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/thehvshah97/msgbridge/core"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeConsumer struct {
	committed []*kgo.Record
}

func (f *fakeConsumer) PollFetches(_ context.Context) kgo.Fetches { return nil }
func (f *fakeConsumer) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	f.committed = append(f.committed, rs...)
	return nil
}
func (f *fakeConsumer) Close() {}

type fakeProducer struct {
	produced []*kgo.Record
	err      error
	errByIdx map[int]error
}

func (f *fakeProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.produced = append(f.produced, rs...)
	res := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		err := f.err
		if f.errByIdx != nil {
			if e, ok := f.errByIdx[i]; ok {
				err = e
			}
		}
		res[i] = kgo.ProduceResult{Record: r, Err: err}
	}
	return res
}
func (f *fakeProducer) Close() {}

func TestParseSourceConfig(t *testing.T) {
	if _, err := parseSourceConfig(json.RawMessage(`{"topic":"orders"}`)); err == nil {
		t.Fatal("expected error when brokers is missing")
	}
	if _, err := parseSourceConfig(json.RawMessage(`{"brokers":["localhost:9092"]}`)); err == nil {
		t.Fatal("expected error when topic is missing")
	}
	if _, err := parseSourceConfig(json.RawMessage(`{"brokers":["localhost:9092"],"topic":"orders","start_offset":"bad"}`)); err == nil {
		t.Fatal("expected error for invalid start_offset")
	}
	cfg, err := parseSourceConfig(json.RawMessage(`{"brokers":["localhost:9092"],"topic":"orders"}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.StartOffset != "earliest" {
		t.Fatalf("got default start_offset %q, want earliest", cfg.StartOffset)
	}
}

func TestRecordToMessageAndAckCommitsOnlyOnSuccess(t *testing.T) {
	fc := &fakeConsumer{}
	src := &Source{client: fc, topic: "orders", group: "bridge"}

	ts := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	rec := &kgo.Record{
		Topic:     "orders",
		Partition: 2,
		Offset:    42,
		Timestamp: ts,
		Key:       []byte("order-99"),
		Value:     []byte(`{"status":"paid"}`),
		Headers:   []kgo.RecordHeader{{Key: "trace-id", Value: []byte("abc")}},
	}

	msg := src.recordToMessage(rec)
	if msg.ID != "orders-2-42" {
		t.Fatalf("got ID %q, want orders-2-42", msg.ID)
	}
	if msg.Key != "order-99" {
		t.Fatalf("got Key %q, want order-99", msg.Key)
	}
	if msg.Source != "kafka:orders" {
		t.Fatalf("got Source %q, want kafka:orders", msg.Source)
	}
	if msg.Headers["trace-id"] != "abc" {
		t.Fatalf("missing trace-id header: %v", msg.Headers)
	}
	if !msg.Timestamp.Equal(ts) {
		t.Fatalf("got Timestamp %v, want %v", msg.Timestamp, ts)
	}

	// Failure must NOT commit the offset.
	msg.Complete(errors.New("sink down"))
	if len(fc.committed) != 0 {
		t.Fatalf("expected 0 commits on failure, got %d", len(fc.committed))
	}

	// Success commits the exact record.
	msg.Complete(nil)
	if len(fc.committed) != 1 || fc.committed[0] != rec {
		t.Fatalf("expected record to be committed on nil ack, got %v", fc.committed)
	}
}

func TestSinkWritePreservesKeyAndHeaders(t *testing.T) {
	fp := &fakeProducer{}
	sink := &Sink{client: fp, topic: "orders-out"}

	msg := core.NewMessage("test", []byte("hello"), nil)
	msg.Key = "k1"
	msg.Headers["content-type"] = "application/json"

	if err := sink.Write(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(fp.produced) != 1 {
		t.Fatalf("got %d produced records, want 1", len(fp.produced))
	}
	rec := fp.produced[0]
	if rec.Topic != "orders-out" || string(rec.Key) != "k1" || string(rec.Value) != "hello" {
		t.Fatalf("unexpected record: topic=%q key=%q value=%q", rec.Topic, rec.Key, rec.Value)
	}
	if len(rec.Headers) != 1 || rec.Headers[0].Key != "content-type" || string(rec.Headers[0].Value) != "application/json" {
		t.Fatalf("unexpected headers: %+v", rec.Headers)
	}
}

func TestSinkWriteBatchPartialFailure(t *testing.T) {
	wantErr := errors.New("broker rejected record")
	fp := &fakeProducer{errByIdx: map[int]error{1: wantErr}}
	sink := &Sink{client: fp, topic: "orders-out"}

	msgs := []core.Message{
		core.NewMessage("test", []byte("one"), nil),
		core.NewMessage("test", []byte("two"), nil),
		core.NewMessage("test", []byte("three"), nil),
	}

	err := sink.WriteBatch(context.Background(), msgs)
	if len(fp.produced) != 3 {
		t.Fatalf("expected 3 produced records, got %d", len(fp.produced))
	}
	var be *core.BatchError
	if !errors.As(err, &be) || len(be.Errors) != 1 || !errors.Is(be.Errors[1], wantErr) {
		t.Fatalf("expected *core.BatchError for index 1 wrapping %v, got %v", wantErr, err)
	}
}
