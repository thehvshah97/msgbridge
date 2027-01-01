package prommetrics

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/thehvshah97/msgbridge/core"
)

// Recorder implements core.Metrics using Prometheus counters and histograms.
type Recorder struct {
	registry  *prometheus.Registry
	processed *prometheus.CounterVec
	dlq       *prometheus.CounterVec
	failed    *prometheus.CounterVec
	retried   *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	batchSize *prometheus.HistogramVec
}

var _ core.Metrics = (*Recorder)(nil)

// New registers msgbridge metrics on the provided registry (or a new one if nil).
func New(reg *prometheus.Registry) *Recorder {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}

	r := &Recorder{
		registry: reg,
		processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "msgbridge_messages_processed_total",
			Help: "Total number of messages successfully processed (including filtered messages).",
		}, []string{"pipeline"}),
		dlq: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "msgbridge_messages_dlq_total",
			Help: "Total number of messages routed to the dead-letter queue.",
		}, []string{"pipeline"}),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "msgbridge_messages_failed_total",
			Help: "Total number of messages that failed without DLQ delivery.",
		}, []string{"pipeline"}),
		retried: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "msgbridge_messages_retried_total",
			Help: "Total number of retry attempts triggered for transforms or sink writes.",
		}, []string{"pipeline"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "msgbridge_message_duration_seconds",
			Help:    "Time taken to process a message or batch from transform through ack/DLQ.",
			Buckets: prometheus.DefBuckets,
		}, []string{"pipeline"}),
		batchSize: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "msgbridge_batch_size",
			Help:    "Number of messages flushed per pipeline batch.",
			Buckets: []float64{1, 2, 5, 10, 25, 50, 100},
		}, []string{"pipeline"}),
	}

	reg.MustRegister(r.processed, r.dlq, r.failed, r.retried, r.duration, r.batchSize)
	return r
}

func (r *Recorder) IncProcessed(pipeline string) { r.processed.WithLabelValues(pipeline).Inc() }
func (r *Recorder) IncDLQ(pipeline string)       { r.dlq.WithLabelValues(pipeline).Inc() }
func (r *Recorder) IncFailed(pipeline string)    { r.failed.WithLabelValues(pipeline).Inc() }
func (r *Recorder) IncRetried(pipeline string)   { r.retried.WithLabelValues(pipeline).Inc() }
func (r *Recorder) ObserveDuration(pipeline string, d time.Duration) {
	r.duration.WithLabelValues(pipeline).Observe(d.Seconds())
}
func (r *Recorder) ObserveBatchSize(pipeline string, size int) {
	r.batchSize.WithLabelValues(pipeline).Observe(float64(size))
}

// Handler returns an HTTP handler exposing /metrics in Prometheus exposition format.
func (r *Recorder) Handler() http.Handler {
	return promhttp.HandlerFor(r.registry, promhttp.HandlerOpts{})
}

// Serve starts an HTTP server exposing /metrics and /healthz until ctx is canceled.
func (r *Recorder) Serve(ctx context.Context, addr string) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", r.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		return nil
	case err := <-errCh:
		return err
	}
}
