package stdin

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestSourceReadLinesEOFAndCancel(t *testing.T) {
	src := &Source{scanner: bufio.NewScanner(strings.NewReader("first\nsecond\n"))}

	m1, err := src.Read(context.Background())
	if err != nil || string(m1.Payload) != "first" || m1.ID != "stdin-1" || m1.Source != "stdin" {
		t.Fatalf("unexpected m1=%+v err=%v", m1, err)
	}
	m2, err := src.Read(context.Background())
	if err != nil || string(m2.Payload) != "second" || m2.ID != "stdin-2" {
		t.Fatalf("unexpected m2=%+v err=%v", m2, err)
	}
	if _, err := src.Read(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := src.Read(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
