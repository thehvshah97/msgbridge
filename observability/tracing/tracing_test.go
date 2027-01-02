package tracing

import (
	"context"
	"errors"
	"testing"

	"github.com/thehvshah97/msgbridge/core"
)

func TestTraceparentRoundTripAndChildSpan(t *testing.T) {
	var spans []Span
	tr := New(func(s Span) { spans = append(spans, s) })

	parentTrace := "4bf92f3577b34da6a3ce929d0e0e4736"
	parentSpan := "00f067aa0ba902b7"
	msg := core.NewMessage("kafka:orders", []byte("hi"), nil)
	msg.ID = "ord-1"
	msg.Headers[TraceparentHeader] = FormatTraceparent(parentTrace, parentSpan, true)

	ctx, end := tr.Start(context.Background(), "orders", &msg)
	active, ok := SpanFromContext(ctx)
	if !ok || active.TraceID != parentTrace || active.ParentSpanID != parentSpan || active.SpanID == parentSpan {
		t.Fatalf("unexpected active span: %+v ok=%v", active, ok)
	}
	end(errors.New("sink failed"))

	if len(spans) != 1 || spans[0].Error != "sink failed" || spans[0].MessageID != "ord-1" {
		t.Fatalf("unexpected exported spans: %+v", spans)
	}
	gotTrace, gotSpan, ok := ParseTraceparent(msg.Headers[TraceparentHeader])
	if !ok || gotTrace != parentTrace || gotSpan != active.SpanID {
		t.Fatalf("unexpected injected traceparent %q", msg.Headers[TraceparentHeader])
	}
}

func TestStartGeneratesTraceWhenMissing(t *testing.T) {
	tr := New(nil)
	msg := core.NewMessage("stdin", []byte("hello"), nil)
	_, end := tr.Start(context.Background(), "p", &msg)
	end(nil)

	if _, _, ok := ParseTraceparent(msg.Headers[TraceparentHeader]); !ok {
		t.Fatalf("expected valid generated traceparent, got %q", msg.Headers[TraceparentHeader])
	}
}
