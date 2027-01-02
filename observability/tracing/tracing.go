package tracing

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/thehvshah97/msgbridge/core"
)

const TraceparentHeader = "traceparent"

// Span captures a single traced message processing execution in W3C Trace Context format.
type Span struct {
	TraceID      string        `json:"trace_id"`
	SpanID       string        `json:"span_id"`
	ParentSpanID string        `json:"parent_span_id,omitempty"`
	Pipeline     string        `json:"pipeline"`
	MessageID    string        `json:"message_id,omitempty"`
	StartTime    time.Time     `json:"start_time"`
	Duration     time.Duration `json:"duration"`
	Error        string        `json:"error,omitempty"`
}

// Exporter receives completed Spans (e.g., structured logging, OTLP bridge, or tests).
type Exporter func(Span)

type spanKey struct{}

// SpanFromContext returns the active trace/span IDs if present in ctx.
func SpanFromContext(ctx context.Context) (Span, bool) {
	s, ok := ctx.Value(spanKey{}).(Span)
	return s, ok
}

// Tracer implements core.Tracer with W3C traceparent extraction and injection.
type Tracer struct {
	mu       sync.Mutex
	exporter Exporter
}

var _ core.Tracer = (*Tracer)(nil)

// New returns a Tracer that passes finished spans to exporter (may be nil).
func New(exporter Exporter) *Tracer {
	return &Tracer{exporter: exporter}
}

// Start extracts an incoming W3C traceparent header (or generates a new trace ID),
// creates a child span ID, injects the updated traceparent onto msg.Headers, and
// returns a completion function that emits the finished Span.
func (t *Tracer) Start(ctx context.Context, pipeline string, msg *core.Message) (context.Context, func(error)) {
	var traceID, parentID string
	if msg != nil && msg.Headers != nil {
		if tid, pid, ok := ParseTraceparent(msg.Headers[TraceparentHeader]); ok {
			traceID = tid
			parentID = pid
		}
	}
	if traceID == "" {
		traceID = randomHex(16)
	}
	spanID := randomHex(8)

	if msg != nil {
		if msg.Headers == nil {
			msg.Headers = make(map[string]string)
		}
		msg.Headers[TraceparentHeader] = FormatTraceparent(traceID, spanID, true)
	}

	span := Span{
		TraceID:      traceID,
		SpanID:       spanID,
		ParentSpanID: parentID,
		Pipeline:     pipeline,
		StartTime:    time.Now().UTC(),
	}
	if msg != nil {
		span.MessageID = msg.ID
	}

	var once sync.Once
	end := func(err error) {
		once.Do(func() {
			span.Duration = time.Since(span.StartTime)
			if err != nil {
				span.Error = err.Error()
			}
			if t.exporter != nil {
				t.mu.Lock()
				exp := t.exporter
				t.mu.Unlock()
				exp(span)
			}
		})
	}

	return context.WithValue(ctx, spanKey{}, span), end
}

// ParseTraceparent parses a W3C traceparent header: "00-<32hex trace>-<16hex span>-<2hex flags>".
func ParseTraceparent(s string) (traceID, spanID string, ok bool) {
	parts := strings.Split(strings.TrimSpace(strings.ToLower(s)), "-")
	if len(parts) != 4 || parts[0] != "00" || len(parts[1]) != 32 || len(parts[2]) != 16 || len(parts[3]) != 2 {
		return "", "", false
	}
	if _, err := hex.DecodeString(parts[1]); err != nil {
		return "", "", false
	}
	if _, err := hex.DecodeString(parts[2]); err != nil {
		return "", "", false
	}
	if parts[1] == strings.Repeat("0", 32) || parts[2] == strings.Repeat("0", 16) {
		return "", "", false
	}
	return parts[1], parts[2], true
}

// FormatTraceparent formats a W3C traceparent header string.
func FormatTraceparent(traceID, spanID string, sampled bool) string {
	flags := "00"
	if sampled {
		flags = "01"
	}
	return fmt.Sprintf("00-%s-%s-%s", traceID, spanID, flags)
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
