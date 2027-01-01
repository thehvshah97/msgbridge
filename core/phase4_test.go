package core

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type batchCaptureSink struct {
	mu      sync.Mutex
	batches [][]Message
	written []Message
	batchFn func(ctx context.Context, msgs []Message) error
	closed  atomic.Bool
}

func (s *batchCaptureSink) Write(_ context.Context, msg Message) error {
	s.mu.Lock()
	s.written = append(s.written, msg)
	s.mu.Unlock()
	return nil
}

func (s *batchCaptureSink) WriteBatch(ctx context.Context, msgs []Message) error {
	cp := make([]Message, len(msgs))
	copy(cp, msgs)
	s.mu.Lock()
	s.batches = append(s.batches, cp)
	s.mu.Unlock()
	if s.batchFn != nil {
		return s.batchFn(ctx, cp)
	}
	s.mu.Lock()
	s.written = append(s.written, cp...)
	s.mu.Unlock()
	return nil
}

func (s *batchCaptureSink) Close() error {
	s.closed.Store(true)
	return nil
}

func (s *batchCaptureSink) snapshot() ([]Message, [][]Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := make([]Message, len(s.written))
	copy(w, s.written)
	b := make([][]Message, len(s.batches))
	copy(b, s.batches)
	return w, b
}

func TestConfigValidationForSinksAndBatch(t *testing.T) {
	cases := []struct {
		name string
		cfg  PipelineConfig
	}{
		{
			name: "neither sink nor sinks",
			cfg:  PipelineConfig{Name: "x", Source: ComponentConfig{Type: "stdin"}},
		},
		{
			name: "both sink and sinks",
			cfg: PipelineConfig{
				Name:   "x",
				Source: ComponentConfig{Type: "stdin"},
				Sink:   ComponentConfig{Type: "stdout"},
				Sinks:  []NamedSinkConfig{{Type: "stdout"}},
			},
		},
		{
			name: "duplicate sink name",
			cfg: PipelineConfig{
				Name:   "x",
				Source: ComponentConfig{Type: "stdin"},
				Sinks:  []NamedSinkConfig{{Name: "a", Type: "stdout"}, {Name: "a", Type: "stdout"}},
			},
		},
		{
			name: "negative batch size",
			cfg: PipelineConfig{
				Name:   "x",
				Source: ComponentConfig{Type: "stdin"},
				Sink:   ComponentConfig{Type: "stdout"},
				Batch:  BatchConfig{Size: -1},
			},
		},
		{
			name: "negative flush interval",
			cfg: PipelineConfig{
				Name:   "x",
				Source: ComponentConfig{Type: "stdin"},
				Sink:   ComponentConfig{Type: "stdout"},
				Batch:  BatchConfig{FlushInterval: Duration(-time.Millisecond)},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestFanoutSinkRoutingAndBatchErrorMapping(t *testing.T) {
	billingErr := errors.New("billing unavailable")
	billing := &batchCaptureSink{
		batchFn: func(_ context.Context, msgs []Message) error {
			// Fail only the second message routed to billing (which is orig index 2).
			return &BatchError{Errors: map[int]error{1: billingErr}}
		},
	}
	audit := &batchCaptureSink{}

	fanout := NewFanoutSink([]SinkTarget{
		{Name: "billing", Sink: billing, Match: map[string]string{"route": "billing"}},
		{Name: "audit", Sink: audit},
	})

	m0 := NewMessage("test", []byte("0"), nil)
	m0.Headers["route"] = "billing"
	m1 := NewMessage("test", []byte("1"), nil)
	m1.Headers["route"] = "other"
	m2 := NewMessage("test", []byte("2"), nil)
	m2.Headers["route"] = "billing"

	err := fanout.WriteBatch(context.Background(), []Message{m0, m1, m2})
	var be *BatchError
	if !errors.As(err, &be) {
		t.Fatalf("expected *BatchError, got %T (%v)", err, err)
	}
	if len(be.Errors) != 1 || !errors.Is(be.Errors[2], billingErr) {
		t.Fatalf("expected only orig index 2 to fail with billingErr, got %v", be.Errors)
	}

	auditWritten, _ := audit.snapshot()
	if len(auditWritten) != 3 {
		t.Fatalf("expected audit sink to receive all 3 messages, got %d", len(auditWritten))
	}
	_, billingBatches := billing.snapshot()
	if len(billingBatches) != 1 || len(billingBatches[0]) != 2 {
		t.Fatalf("expected billing sink batch of 2 messages, got %+v", billingBatches)
	}

	if err := fanout.Close(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}
	if !billing.closed.Load() || !audit.closed.Load() {
		t.Fatal("expected all targets closed")
	}
}

func TestPipelineBatchPartialFailureRetriesOnlyFailedAndDLQsPoison(t *testing.T) {
	var (
		mu   sync.Mutex
		acks = make(map[string]error)
	)
	recordAck := func(id string) AckFunc {
		return func(err error) {
			mu.Lock()
			acks[id] = err
			mu.Unlock()
		}
	}

	msgs := []Message{
		{ID: "m1", Payload: []byte("ok-1"), Ack: recordAck("m1")},
		{ID: "m2", Payload: []byte("transient"), Ack: recordAck("m2")},
		{ID: "m3", Payload: []byte("poison"), Ack: recordAck("m3")},
	}

	var calls atomic.Int32
	sink := &batchCaptureSink{}
	sink.batchFn = func(_ context.Context, batch []Message) error {
		n := calls.Add(1)
		errs := make(map[int]error)
		for i, m := range batch {
			switch m.ID {
			case "m2":
				if n == 1 {
					errs[i] = errors.New("temporary blip")
					continue
				}
			case "m3":
				errs[i] = errors.New("permanent bad")
				continue
			}
			sink.mu.Lock()
			sink.written = append(sink.written, m)
			sink.mu.Unlock()
		}
		if len(errs) == 0 {
			return nil
		}
		return &BatchError{Errors: errs}
	}
	dlq := &threadSafeSink{}

	p := &Pipeline{
		Name:   "batch-partial",
		Source: &sliceSource{messages: msgs},
		Sink:   sink,
		DLQ:    dlq,
		Batch: BatchConfig{
			Size:          10,
			FlushInterval: Duration(50 * time.Millisecond),
		},
		Retry: RetryConfig{
			MaxAttempts:  2,
			InitialDelay: Duration(time.Millisecond),
			MaxDelay:     Duration(2 * time.Millisecond),
		},
		Logger:      discardLogger(),
		randFloat64: func() float64 { return 0 },
	}

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	written, batches := sink.snapshot()
	if len(batches) != 2 {
		t.Fatalf("expected 2 batch calls, got %d", len(batches))
	}
	if len(batches[0]) != 3 || len(batches[1]) != 2 {
		t.Fatalf("expected retry batch to contain only the 2 failed msgs, got sizes %d and %d", len(batches[0]), len(batches[1]))
	}
	if len(written) != 2 {
		t.Fatalf("expected m1 and m2 written once each, got %d", len(written))
	}

	dlqMsgs := dlq.snapshot()
	if len(dlqMsgs) != 1 || dlqMsgs[0].ID != "m3" {
		t.Fatalf("expected m3 in DLQ, got %+v", dlqMsgs)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, id := range []string{"m1", "m2", "m3"} {
		if acks[id] != nil {
			t.Fatalf("expected %s acked nil, got %v", id, acks[id])
		}
	}
}

func TestBuildPipelineFanoutClosesOnError(t *testing.T) {
	src := &chanSource{ch: make(chan Message)}
	first := &threadSafeSink{}

	reg := NewRegistry()
	reg.RegisterSource("s", func(_ json.RawMessage) (Source, error) { return src, nil })
	reg.RegisterSink("k", func(_ json.RawMessage) (Sink, error) { return first, nil })

	_, err := BuildPipeline(PipelineConfig{
		Name:   "bad-fanout",
		Source: ComponentConfig{Type: "s"},
		Sinks: []NamedSinkConfig{
			{Name: "ok", Type: "k"},
			{Name: "missing", Type: "nope"},
		},
	}, reg, discardLogger())
	if err == nil {
		t.Fatal("expected build error")
	}
	if !src.closed.Load() || !first.closed.Load() {
		t.Fatalf("expected source and first sink closed, got src=%v first=%v", src.closed.Load(), first.closed.Load())
	}
}
