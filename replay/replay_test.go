package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thehvshah97/msgbridge/core"
)

type captureSink struct {
	written []core.Message
	failID  string
}

func (s *captureSink) Write(_ context.Context, msg core.Message) error {
	if s.failID != "" && msg.ID == s.failID {
		return errors.New("replay write failed")
	}
	s.written = append(s.written, msg)
	return nil
}

func (s *captureSink) Close() error { return nil }

func TestReplayServerListAndReplay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dlq.jsonl")

	m1 := core.NewMessage("kafka:orders", []byte(`{"id":1}`), nil)
	m1.ID = "m1"
	m1.Headers["trace"] = "t1"
	m1.Headers["dlq.error"] = "timeout"
	m1.Headers["dlq.attempts"] = "3"
	m1.Headers["dlq.pipeline"] = "orders"

	m2 := core.NewMessage("kafka:orders", []byte(`{"id":2}`), nil)
	m2.ID = "m2"
	m2.Headers["dlq.error"] = "bad"

	b1, _ := json.Marshal(m1)
	b2, _ := json.Marshal(m2)
	if err := os.WriteFile(path, append(append(b1, '\n'), append(b2, '\n')...), 0o644); err != nil {
		t.Fatal(err)
	}

	sink := &captureSink{failID: "m2"}
	srv := NewServer(path, sink)
	handler := srv.Handler()

	// UI renders.
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/", nil))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "DLQ Replay UI") {
		t.Fatalf("unexpected UI response: code=%d", rr.Code)
	}

	// List returns decoded payload text and dlq metadata.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/messages", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", rr.Code, rr.Body.String())
	}
	var listResp struct {
		Count    int     `json:"count"`
		Messages []Entry `json:"messages"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &listResp); err != nil {
		t.Fatal(err)
	}
	if listResp.Count != 2 || listResp.Messages[0].PayloadText != `{"id":1}` || listResp.Messages[0].DLQError != "timeout" {
		t.Fatalf("unexpected list response: %+v", listResp)
	}

	// Replay all reports partial failure and strips dlq.* headers by default.
	rr = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/replay", bytes.NewBufferString(`{"indices":[0,1,99]}`))
	handler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("replay status=%d body=%s", rr.Code, rr.Body.String())
	}
	var res ReplayResult
	if err := json.Unmarshal(rr.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if res.Replayed != 1 || res.Failed != 2 {
		t.Fatalf("unexpected replay result: %+v", res)
	}
	if len(sink.written) != 1 || sink.written[0].Headers["trace"] != "t1" || sink.written[0].Headers["dlq.error"] != "" {
		t.Fatalf("expected dlq.* stripped and trace preserved, got %+v", sink.written)
	}
}
