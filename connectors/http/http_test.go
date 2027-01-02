package httpconn

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/thehvshah97/msgbridge/core"
)

func TestParseConfigs(t *testing.T) {
	if _, err := parseSourceConfig(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error when addr is missing")
	}
	if _, err := parseSinkConfig(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error when url is missing")
	}
}

func TestSourceWebhookAckControlsHTTPStatus(t *testing.T) {
	src := &Source{
		msgs:       make(chan core.Message, 2),
		ackTimeout: 2 * time.Second,
		maxBody:    1024,
		closed:     make(chan struct{}),
	}

	req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewBufferString(`{"ok":true}`))
	req.Header.Set(idHeader, "evt-1")
	req.Header.Set(keyHeader, "cust-1")
	req.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	rr := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		src.handleWebhook(rr, req)
		close(done)
	}()

	msg, err := src.Read(context.Background())
	if err != nil {
		t.Fatalf("unexpected read error: %v", err)
	}
	if msg.ID != "evt-1" || msg.Key != "cust-1" || msg.Headers["traceparent"] == "" {
		t.Fatalf("unexpected message: %+v", msg)
	}
	msg.Complete(nil)
	<-done
	if rr.Code != http.StatusOK {
		t.Fatalf("got status %d, want 200", rr.Code)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestSinkWritePropagatesHeadersAndChecksStatus(t *testing.T) {
	var gotID, gotKey, gotTrace, gotBody string
	sink := &Sink{
		client: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				gotID = r.Header.Get(idHeader)
				gotKey = r.Header.Get(keyHeader)
				gotTrace = r.Header.Get("traceparent")
				var buf bytes.Buffer
				_, _ = buf.ReadFrom(r.Body)
				gotBody = buf.String()
				rr := httptest.NewRecorder()
				rr.WriteHeader(http.StatusAccepted)
				return rr.Result(), nil
			}),
		},
		url:    "https://example.test/hook",
		method: http.MethodPost,
	}

	msg := core.NewMessage("test", []byte(`{"id":7}`), nil)
	msg.ID = "m7"
	msg.Key = "k7"
	msg.Headers["traceparent"] = "00-abc-def-01"
	if err := sink.Write(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotID != "m7" || gotKey != "k7" || gotTrace != "00-abc-def-01" || gotBody != `{"id":7}` {
		t.Fatalf("unexpected request: id=%q key=%q trace=%q body=%q", gotID, gotKey, gotTrace, gotBody)
	}

	badSink := &Sink{
		client: &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				rr := httptest.NewRecorder()
				rr.WriteHeader(http.StatusInternalServerError)
				return rr.Result(), nil
			}),
		},
		url:    "https://example.test/hook",
		method: http.MethodPost,
	}
	if err := badSink.Write(context.Background(), msg); err == nil {
		t.Fatal("expected error for 500 status")
	}
}
