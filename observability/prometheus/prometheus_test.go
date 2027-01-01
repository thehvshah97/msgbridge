package prommetrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRecorderExposesPrometheusMetrics(t *testing.T) {
	rec := New(nil)
	rec.IncProcessed("orders")
	rec.IncProcessed("orders")
	rec.IncDLQ("orders")
	rec.IncFailed("orders")
	rec.IncRetried("orders")
	rec.ObserveDuration("orders", 150*time.Millisecond)
	rec.ObserveBatchSize("orders", 10)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec.Handler().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("got status %d, want 200", rr.Code)
	}
	body := rr.Body.String()
	for _, want := range []string{
		`msgbridge_messages_processed_total{pipeline="orders"} 2`,
		`msgbridge_messages_dlq_total{pipeline="orders"} 1`,
		`msgbridge_messages_failed_total{pipeline="orders"} 1`,
		`msgbridge_messages_retried_total{pipeline="orders"} 1`,
		`msgbridge_message_duration_seconds_count{pipeline="orders"} 1`,
		`msgbridge_batch_size_count{pipeline="orders"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing metric line %q in:\n%s", want, body)
		}
	}
}
