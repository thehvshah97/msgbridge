package core

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRunAllCompletesAndPropagatesCancellationOnFatal(t *testing.T) {
	p1 := &Pipeline{
		Name:   "p1",
		Source: &sliceSource{messages: []Message{NewMessage("test", []byte("1"), nil)}},
		Sink:   &threadSafeSink{},
		Logger: discardLogger(),
	}
	p2 := &Pipeline{
		Name:   "p2",
		Source: &sliceSource{messages: []Message{NewMessage("test", []byte("2"), nil)}},
		Sink:   &threadSafeSink{},
		Logger: discardLogger(),
	}
	if err := RunAll(context.Background(), []*Pipeline{p1, p2}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	wantErr := errors.New("p1 boom")
	ch := make(chan Message)
	blocking := &Pipeline{
		Name:            "blocker",
		Source:          &chanSource{ch: ch},
		Sink:            &threadSafeSink{},
		ShutdownTimeout: time.Second,
		Logger:          discardLogger(),
	}
	failing := &Pipeline{
		Name:   "failing",
		Source: &sliceSource{messages: []Message{NewMessage("test", []byte("x"), nil)}},
		Sink:   &threadSafeSink{writeFn: func(_ context.Context, _ Message) error { return wantErr }},
		Logger: discardLogger(),
	}

	err := RunAll(context.Background(), []*Pipeline{blocking, failing})
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}
}
