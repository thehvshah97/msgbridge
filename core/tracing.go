package core

import "context"

// Tracer starts a span around message processing and may read/inject trace
// propagation headers (e.g. W3C traceparent) directly on msg.Headers.
type Tracer interface {
	Start(ctx context.Context, pipeline string, msg *Message) (context.Context, func(error))
}

// NoopTracer is the default Tracer that performs no tracing.
type NoopTracer struct{}

func (NoopTracer) Start(ctx context.Context, _ string, _ *Message) (context.Context, func(error)) {
	return ctx, func(error) {}
}
