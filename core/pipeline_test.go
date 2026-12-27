package core

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
)

type sliceSource struct {
	messages []Message
	idx      int
}

func (s *sliceSource) Read(_ context.Context) (Message, error) {
	if s.idx >= len(s.messages) {
		return Message{}, io.EOF
	}
	m := s.messages[s.idx]
	s.idx++
	return m, nil
}

func (s *sliceSource) Close() error { return nil }

type captureSink struct {
	written []Message
	failErr error
}

func (s *captureSink) Write(_ context.Context, msg Message) error {
	if s.failErr != nil {
		return s.failErr
	}
	s.written = append(s.written, msg)
	return nil
}

func (s *captureSink) Close() error { return nil }

type funcTransform func(ctx context.Context, msg Message) ([]Message, error)

func (f funcTransform) Apply(ctx context.Context, msg Message) ([]Message, error) {
	return f(ctx, msg)
}

func TestPipelinePassthroughAndAck(t *testing.T) {
	var acks []error
	src := &sliceSource{
		messages: []Message{
			NewMessage("test", []byte("one"), func(err error) { acks = append(acks, err) }),
			NewMessage("test", []byte("two"), func(err error) { acks = append(acks, err) }),
		},
	}
	sink := &captureSink{}

	p := &Pipeline{
		Name:   "passthrough",
		Source: src,
		Sink:   sink,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sink.written) != 2 {
		t.Fatalf("got %d written messages, want 2", len(sink.written))
	}
	if len(acks) != 2 || acks[0] != nil || acks[1] != nil {
		t.Fatalf("unexpected acks: %v", acks)
	}
}

func TestPipelineFilterStillAcksNil(t *testing.T) {
	var ackErr error
	acked := false
	src := &sliceSource{
		messages: []Message{
			NewMessage("test", []byte("drop-me"), func(err error) {
				acked = true
				ackErr = err
			}),
		},
	}
	sink := &captureSink{}
	dropAll := funcTransform(func(_ context.Context, _ Message) ([]Message, error) {
		return nil, nil
	})

	p := &Pipeline{
		Name:       "filter",
		Source:     src,
		Transforms: []Transform{dropAll},
		Sink:       sink,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sink.written) != 0 {
		t.Fatalf("got %d written messages, want 0", len(sink.written))
	}
	if !acked || ackErr != nil {
		t.Fatalf("expected nil ack, got acked=%v err=%v", acked, ackErr)
	}
}

func TestPipelineSplitTransform(t *testing.T) {
	src := &sliceSource{
		messages: []Message{
			NewMessage("test", []byte("a,b,c"), nil),
		},
	}
	sink := &captureSink{}
	splitter := funcTransform(func(_ context.Context, msg Message) ([]Message, error) {
		parts := strings.Split(string(msg.Payload), ",")
		out := make([]Message, 0, len(parts))
		for _, part := range parts {
			cp := msg.Clone()
			cp.Payload = []byte(part)
			out = append(out, cp)
		}
		return out, nil
	})

	p := &Pipeline{
		Name:       "split",
		Source:     src,
		Transforms: []Transform{splitter},
		Sink:       sink,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sink.written) != 3 {
		t.Fatalf("got %d written messages, want 3", len(sink.written))
	}
}

func TestPipelineSinkErrorNacks(t *testing.T) {
	wantErr := errors.New("boom")
	var gotAck error
	src := &sliceSource{
		messages: []Message{
			NewMessage("test", []byte("hello"), func(err error) { gotAck = err }),
		},
	}
	sink := &captureSink{failErr: wantErr}

	p := &Pipeline{
		Name:   "fail",
		Source: src,
		Sink:   sink,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	err := p.Run(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("got error %v, want %v", err, wantErr)
	}
	if !errors.Is(gotAck, wantErr) {
		t.Fatalf("got ack error %v, want %v", gotAck, wantErr)
	}
}
