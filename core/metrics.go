package core

import "time"

// Metrics receives pipeline processing events so observability backends
// (Prometheus, OpenTelemetry, etc.) can live outside core with zero core dependencies.
type Metrics interface {
	IncProcessed(pipeline string)
	IncDLQ(pipeline string)
	IncFailed(pipeline string)
	IncRetried(pipeline string)
	ObserveDuration(pipeline string, d time.Duration)
	ObserveBatchSize(pipeline string, size int)
}

// NoopMetrics is the default Metrics implementation that discards all events.
type NoopMetrics struct{}

func (NoopMetrics) IncProcessed(string)                   {}
func (NoopMetrics) IncDLQ(string)                         {}
func (NoopMetrics) IncFailed(string)                      {}
func (NoopMetrics) IncRetried(string)                     {}
func (NoopMetrics) ObserveDuration(string, time.Duration) {}
func (NoopMetrics) ObserveBatchSize(string, int)          {}
