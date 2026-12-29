package core

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type threadSafeSink struct {
	mu      sync.Mutex
	written []Message
	writeFn func(ctx context.Context, msg Message) error
	closed  atomic.Bool
}

func (s *threadSafeSink) Write(ctx context.Context, msg Message) error {
	if s.writeFn != nil {
		if err := s.writeFn(ctx, msg); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.written = append(s.written, msg)
	s.mu.Unlock()
	return nil
}

func (s *threadSafeSink) Close() error {
	s.closed.Store(true)
	return nil
}

func (s *threadSafeSink) snapshot() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Message, len(s.written))
	copy(out, s.written)
	return out
}

type chanSource struct {
	ch     chan Message
	closed atomic.Bool
}

func (s *chanSource) Read(ctx context.Context) (Message, error) {
	select {
	case msg, ok := <-s.ch:
		if !ok {
			return Message{}, io.EOF
		}
		return msg, nil
	case <-ctx.Done():
		return Message{}, ctx.Err()
	}
}

func (s *chanSource) Close() error {
	s.closed.Store(true)
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestDurationJSONAndConfigValidation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pipeline.json")
	content := `{
		"name": "reliable",
		"source": {"type": "stdin"},
		"sink": {"type": "stdout"},
		"dlq": {"type": "file", "config": {"path": "dlq.jsonl"}},
		"retry": {"max_attempts": 4, "initial_delay": "250ms", "max_delay": "5s"},
		"concurrency": 4,
		"buffer_size": 16,
		"shutdown_timeout": "15s"
	}`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadPipelineConfig(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Retry.MaxAttempts != 4 || cfg.Retry.InitialDelay.Duration() != 250*time.Millisecond || cfg.Retry.MaxDelay.Duration() != 5*time.Second {
		t.Fatalf("unexpected retry config: %+v", cfg.Retry)
	}
	if cfg.Concurrency != 4 || cfg.BufferSize != 16 || cfg.ShutdownTimeout.Duration() != 15*time.Second {
		t.Fatalf("unexpected concurrency/drain config: %+v", cfg)
	}

	b, err := json.Marshal(cfg.Retry.InitialDelay)
	if err != nil || string(b) != `"250ms"` {
		t.Fatalf("unexpected marshaled duration: %s (err=%v)", b, err)
	}

	badConfigs := []struct {
		name string
		cfg  PipelineConfig
	}{
		{
			name: "missing dlq type",
			cfg:  PipelineConfig{Name: "x", Source: ComponentConfig{Type: "stdin"}, Sink: ComponentConfig{Type: "stdout"}, DLQ: &ComponentConfig{}},
		},
		{
			name: "negative max_attempts",
			cfg:  PipelineConfig{Name: "x", Source: ComponentConfig{Type: "stdin"}, Sink: ComponentConfig{Type: "stdout"}, Retry: RetryConfig{MaxAttempts: -1}},
		},
		{
			name: "max_delay smaller than initial_delay",
			cfg:  PipelineConfig{Name: "x", Source: ComponentConfig{Type: "stdin"}, Sink: ComponentConfig{Type: "stdout"}, Retry: RetryConfig{InitialDelay: Duration(time.Second), MaxDelay: Duration(100 * time.Millisecond)}},
		},
		{
			name: "negative concurrency",
			cfg:  PipelineConfig{Name: "x", Source: ComponentConfig{Type: "stdin"}, Sink: ComponentConfig{Type: "stdout"}, Concurrency: -2},
		},
		{
			name: "negative buffer_size",
			cfg:  PipelineConfig{Name: "x", Source: ComponentConfig{Type: "stdin"}, Sink: ComponentConfig{Type: "stdout"}, BufferSize: -1},
		},
		{
			name: "negative shutdown_timeout",
			cfg:  PipelineConfig{Name: "x", Source: ComponentConfig{Type: "stdin"}, Sink: ComponentConfig{Type: "stdout"}, ShutdownTimeout: Duration(-time.Second)},
		},
	}
	for _, tc := range badConfigs {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}

	var d Duration
	if err := json.Unmarshal([]byte(`"not-a-duration"`), &d); err == nil {
		t.Fatal("expected error for invalid duration string")
	}
	if err := json.Unmarshal([]byte(`123`), &d); err == nil {
		t.Fatal("expected error for non-string duration")
	}
}

func TestBackoffDelayEqualJitterAndOverflowCap(t *testing.T) {
	zeroRand := func() float64 { return 0 }
	maxRand := func() float64 { return 0.9999 }

	if got := backoffDelay(1, 100*time.Millisecond, time.Second, zeroRand); got != 50*time.Millisecond {
		t.Fatalf("attempt 1 min jitter: got %v, want 50ms", got)
	}
	if got := backoffDelay(2, 100*time.Millisecond, time.Second, zeroRand); got != 100*time.Millisecond {
		t.Fatalf("attempt 2 min jitter: got %v, want 100ms", got)
	}
	if got := backoffDelay(3, 100*time.Millisecond, time.Second, zeroRand); got != 200*time.Millisecond {
		t.Fatalf("attempt 3 min jitter: got %v, want 200ms", got)
	}
	// Very large attempt must cap cleanly at maxDelay without overflowing.
	if got := backoffDelay(200, 100*time.Millisecond, time.Second, zeroRand); got != 500*time.Millisecond {
		t.Fatalf("attempt 200 min jitter: got %v, want 500ms", got)
	}
	if got := backoffDelay(200, 100*time.Millisecond, time.Second, maxRand); got <= 500*time.Millisecond || got >= time.Second {
		t.Fatalf("attempt 200 max jitter out of bounds: got %v", got)
	}
}

func TestPipelineRetrySucceedsForTransformAndSink(t *testing.T) {
	var ackErr error
	acked := false

	src := &sliceSource{
		messages: []Message{
			NewMessage("test", []byte("orig"), func(err error) {
				acked = true
				ackErr = err
			}),
		},
	}

	var transformCalls atomic.Int32
	flakyTransform := funcTransform(func(_ context.Context, msg Message) ([]Message, error) {
		n := transformCalls.Add(1)
		// Mutate payload/headers on every call to prove cloning isolates retries.
		if string(msg.Payload) != "orig" {
			return nil, errors.New("payload was mutated across retry attempts")
		}
		msg.Payload = []byte("transformed")
		if n == 1 {
			return nil, errors.New("transient transform error")
		}
		return []Message{msg}, nil
	})

	var sinkCalls atomic.Int32
	sink := &threadSafeSink{
		writeFn: func(_ context.Context, _ Message) error {
			if sinkCalls.Add(1) == 1 {
				return errors.New("transient sink error")
			}
			return nil
		},
	}

	p := &Pipeline{
		Name:       "retry-ok",
		Source:     src,
		Transforms: []Transform{flakyTransform},
		Sink:       sink,
		Retry: RetryConfig{
			MaxAttempts:  3,
			InitialDelay: Duration(time.Millisecond),
			MaxDelay:     Duration(5 * time.Millisecond),
		},
		Logger:      discardLogger(),
		randFloat64: func() float64 { return 0 },
	}

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if transformCalls.Load() != 3 || sinkCalls.Load() != 2 {
		t.Fatalf("unexpected call counts: transform=%d sink=%d, want 3 and 2", transformCalls.Load(), sinkCalls.Load())
	}
	if !acked || ackErr != nil {
		t.Fatalf("expected nil ack, got acked=%v err=%v", acked, ackErr)
	}
	if written := sink.snapshot(); len(written) != 1 || string(written[0].Payload) != "transformed" {
		t.Fatalf("unexpected written messages: %+v", written)
	}
}

func TestPipelineDLQReceivesOriginalMessageAndAcksNil(t *testing.T) {
	var acks []error
	bad := NewMessage("test", []byte("poison"), func(err error) { acks = append(acks, err) })
	bad.ID = "msg-bad"
	bad.Headers["trace"] = "t1"
	good := NewMessage("test", []byte("ok"), func(err error) { acks = append(acks, err) })
	good.ID = "msg-good"

	src := &sliceSource{messages: []Message{bad, good}}
	mutator := funcTransform(func(_ context.Context, msg Message) ([]Message, error) {
		msg.Payload = []byte("mutated-" + string(msg.Payload))
		msg.Headers["mutated"] = "yes"
		return []Message{msg}, nil
	})

	sink := &threadSafeSink{
		writeFn: func(_ context.Context, msg Message) error {
			if msg.ID == "msg-bad" {
				return errors.New("permanent failure")
			}
			return nil
		},
	}
	dlq := &threadSafeSink{}

	p := &Pipeline{
		Name:       "dlq-flow",
		Source:     src,
		Transforms: []Transform{mutator},
		Sink:       sink,
		DLQ:        dlq,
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
	if len(acks) != 2 || acks[0] != nil || acks[1] != nil {
		t.Fatalf("expected both messages acked nil, got %v", acks)
	}
	if got := sink.snapshot(); len(got) != 1 || got[0].ID != "msg-good" {
		t.Fatalf("expected only msg-good in sink, got %+v", got)
	}

	dlqMsgs := dlq.snapshot()
	if len(dlqMsgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqMsgs))
	}
	dm := dlqMsgs[0]
	if string(dm.Payload) != "poison" {
		t.Fatalf("expected unmutated original payload in DLQ, got %q", dm.Payload)
	}
	if dm.Headers["trace"] != "t1" || dm.Headers["mutated"] != "" {
		t.Fatalf("unexpected original headers in DLQ: %v", dm.Headers)
	}
	if dm.Headers["dlq.attempts"] != "2" || dm.Headers["dlq.pipeline"] != "dlq-flow" || dm.Headers["dlq.error"] == "" || dm.Headers["dlq.timestamp"] == "" {
		t.Fatalf("missing dlq.* headers: %v", dm.Headers)
	}
}

func TestPipelineDLQWriteFailureNacksAndStops(t *testing.T) {
	sinkErr := errors.New("sink down")
	dlqErr := errors.New("dlq down")
	var gotAck error

	src := &sliceSource{
		messages: []Message{
			NewMessage("test", []byte("msg"), func(err error) { gotAck = err }),
		},
	}
	sink := &threadSafeSink{writeFn: func(_ context.Context, _ Message) error { return sinkErr }}
	dlq := &threadSafeSink{writeFn: func(_ context.Context, _ Message) error { return dlqErr }}

	p := &Pipeline{
		Name:   "dlq-fail",
		Source: src,
		Sink:   sink,
		DLQ:    dlq,
		Logger: discardLogger(),
	}

	err := p.Run(context.Background())
	if !errors.Is(err, sinkErr) || !errors.Is(err, dlqErr) {
		t.Fatalf("expected wrapped sink+dlq error, got %v", err)
	}
	if !errors.Is(gotAck, sinkErr) || !errors.Is(gotAck, dlqErr) {
		t.Fatalf("expected ack error with sink+dlq errors, got %v", gotAck)
	}
}

func TestPipelineBoundedConcurrency(t *testing.T) {
	const (
		workers = 3
		total   = 6
	)

	var (
		inFlight atomic.Int32
		maxSeen  atomic.Int32
		acks     atomic.Int32
		allBusy  = make(chan struct{})
		release  = make(chan struct{})
	)
	var once sync.Once

	msgs := make([]Message, 0, total)
	for range total {
		msgs = append(msgs, NewMessage("test", []byte("x"), func(err error) {
			if err == nil {
				acks.Add(1)
			}
		}))
	}

	sink := &threadSafeSink{
		writeFn: func(_ context.Context, _ Message) error {
			cur := inFlight.Add(1)
			for {
				prev := maxSeen.Load()
				if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur == workers {
				once.Do(func() { close(allBusy) })
			}
			<-release
			inFlight.Add(-1)
			return nil
		},
	}

	p := &Pipeline{
		Name:        "concurrent",
		Source:      &sliceSource{messages: msgs},
		Sink:        sink,
		Concurrency: workers,
		BufferSize:  total,
		Logger:      discardLogger(),
	}

	done := make(chan error, 1)
	go func() { done <- p.Run(context.Background()) }()

	select {
	case <-allBusy:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("timed out waiting for workers to become concurrently busy")
	}

	time.Sleep(15 * time.Millisecond)
	close(release)

	if err := <-done; err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if maxSeen.Load() != workers {
		t.Fatalf("got peak concurrency %d, want %d", maxSeen.Load(), workers)
	}
	if len(sink.snapshot()) != total || acks.Load() != total {
		t.Fatalf("got written=%d acks=%d, want %d", len(sink.snapshot()), acks.Load(), total)
	}
}

func TestPipelineGracefulDrainCompletesInFlight(t *testing.T) {
	ch := make(chan Message, 1)
	started := make(chan struct{})
	var (
		attempts atomic.Int32
		ackErr   error
		acked    atomic.Bool
	)

	ch <- NewMessage("test", []byte("inflight"), func(err error) {
		ackErr = err
		acked.Store(true)
	})

	sink := &threadSafeSink{
		writeFn: func(_ context.Context, _ Message) error {
			if attempts.Add(1) == 1 {
				close(started)
				return errors.New("transient failure during shutdown")
			}
			return nil
		},
	}

	p := &Pipeline{
		Name:   "drain-ok",
		Source: &chanSource{ch: ch},
		Sink:   sink,
		Retry: RetryConfig{
			MaxAttempts:  2,
			InitialDelay: Duration(30 * time.Millisecond),
			MaxDelay:     Duration(50 * time.Millisecond),
		},
		ShutdownTimeout: time.Second,
		Logger:          discardLogger(),
		randFloat64:     func() float64 { return 0 },
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	<-started
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("expected clean drain, got error: %v", err)
	}
	if !acked.Load() || ackErr != nil {
		t.Fatalf("expected nil ack after drain retry, got acked=%v err=%v", acked.Load(), ackErr)
	}
	if len(sink.snapshot()) != 1 {
		t.Fatalf("expected 1 written message after drain, got %d", len(sink.snapshot()))
	}
}

func TestPipelineGracefulDrainTimeoutNacks(t *testing.T) {
	ch := make(chan Message, 1)
	started := make(chan struct{})
	var (
		ackErr error
		acked  atomic.Bool
	)

	ch <- NewMessage("test", []byte("stuck"), func(err error) {
		ackErr = err
		acked.Store(true)
	})

	sink := &threadSafeSink{
		writeFn: func(ctx context.Context, _ Message) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		},
	}

	p := &Pipeline{
		Name:            "drain-timeout",
		Source:          &chanSource{ch: ch},
		Sink:            sink,
		ShutdownTimeout: 30 * time.Millisecond,
		Logger:          discardLogger(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	<-started
	cancel()

	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected drain timeout cancellation error, got %v", err)
	}
	if !acked.Load() || !errors.Is(ackErr, context.Canceled) {
		t.Fatalf("expected message nacked on drain timeout, got acked=%v err=%v", acked.Load(), ackErr)
	}
}

func TestPipelineFatalErrorNacksBufferedMessages(t *testing.T) {
	var (
		mu       sync.Mutex
		acks     = make(map[string]error)
		attempts atomic.Int32
		allRead  = make(chan struct{})
		release  = make(chan struct{})
	)
	recordAck := func(id string) AckFunc {
		return func(err error) {
			mu.Lock()
			acks[id] = err
			mu.Unlock()
		}
	}

	msgs := []Message{
		{ID: "m1", Payload: []byte("1"), Ack: recordAck("m1")},
		{ID: "m2", Payload: []byte("2"), Ack: recordAck("m2")},
		{ID: "m3", Payload: []byte("3"), Ack: recordAck("m3")},
	}
	src := &notifySliceSource{
		messages: msgs,
		onAllRead: func() {
			close(allRead)
		},
	}
	wantErr := errors.New("sink fatal")
	sink := &threadSafeSink{
		writeFn: func(_ context.Context, _ Message) error {
			attempts.Add(1)
			<-release
			return wantErr
		},
	}

	p := &Pipeline{
		Name:        "fatal-drain",
		Source:      src,
		Sink:        sink,
		Concurrency: 1,
		BufferSize:  3,
		Logger:      discardLogger(),
	}

	done := make(chan error, 1)
	go func() { done <- p.Run(context.Background()) }()

	<-allRead
	// Give the reader goroutine a moment to enqueue m3 into the buffered channel.
	time.Sleep(15 * time.Millisecond)
	close(release)

	err := <-done
	if !errors.Is(err, wantErr) {
		t.Fatalf("got error %v, want %v", err, wantErr)
	}
	if attempts.Load() != 1 {
		t.Fatalf("expected buffered messages to skip sink after fatal error, got %d write attempts", attempts.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	for _, id := range []string{"m1", "m2", "m3"} {
		if !errors.Is(acks[id], wantErr) {
			t.Fatalf("expected message %s nacked with %v, got %v", id, wantErr, acks[id])
		}
	}
}

type notifySliceSource struct {
	messages  []Message
	idx       int
	onAllRead func()
}

func (s *notifySliceSource) Read(_ context.Context) (Message, error) {
	if s.idx >= len(s.messages) {
		return Message{}, io.EOF
	}
	m := s.messages[s.idx]
	s.idx++
	if s.idx == len(s.messages) && s.onAllRead != nil {
		s.onAllRead()
	}
	return m, nil
}

func (s *notifySliceSource) Close() error { return nil }

func TestBuildPipelineClosesResourcesOnDLQError(t *testing.T) {
	src := &chanSource{ch: make(chan Message)}
	sink := &threadSafeSink{}

	reg := NewRegistry()
	reg.RegisterSource("s", func(_ json.RawMessage) (Source, error) { return src, nil })
	reg.RegisterSink("k", func(_ json.RawMessage) (Sink, error) { return sink, nil })

	_, err := BuildPipeline(PipelineConfig{
		Name:   "bad-dlq",
		Source: ComponentConfig{Type: "s"},
		Sink:   ComponentConfig{Type: "k"},
		DLQ:    &ComponentConfig{Type: "missing"},
	}, reg, discardLogger())
	if err == nil {
		t.Fatal("expected error when DLQ type is unknown")
	}
	if !src.closed.Load() || !sink.closed.Load() {
		t.Fatalf("expected source and sink closed on DLQ build error, got src=%v sink=%v", src.closed.Load(), sink.closed.Load())
	}
}
