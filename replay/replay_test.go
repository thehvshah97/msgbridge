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

func TestReplayServerPaginationStateEditAndArchive(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dlq.jsonl")

	m1 := core.NewMessage("kafka:orders", []byte(`{"id":1}`), nil)
	m1.ID = "m1"
	m1.Headers["trace"] = "t1"
	m1.Headers["dlq.error"] = "timeout"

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

	// Pagination returns 1 entry with total=2.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/messages?offset=0&limit=1", nil))
	var listResp struct {
		Count    int     `json:"count"`
		Messages []Entry `json:"messages"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &listResp); err != nil {
		t.Fatal(err)
	}
	if listResp.Count != 2 || len(listResp.Messages) != 1 || listResp.Messages[0].PayloadText != `{"id":1}` {
		t.Fatalf("unexpected paginated list response: %+v", listResp)
	}

	// Replay reports partial failure and marks m1 as replayed.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/replay", bytes.NewBufferString(`{"indices":[0,1,99]}`)))
	var res ReplayResult
	if err := json.Unmarshal(rr.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if res.Replayed != 1 || res.Failed != 2 {
		t.Fatalf("unexpected replay result: %+v", res)
	}
	if sink.written[0].Headers["trace"] != "t1" || sink.written[0].Headers["dlq.error"] != "" {
		t.Fatalf("expected dlq.* stripped and trace preserved, got %+v", sink.written[0].Headers)
	}

	// Replaying with skip_replayed skips m1.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/replay", bytes.NewBufferString(`{"indices":[0],"skip_replayed":true}`)))
	res = ReplayResult{}
	_ = json.Unmarshal(rr.Body.Bytes(), &res)
	if res.Skipped != 1 || res.Replayed != 0 {
		t.Fatalf("expected m1 skipped, got %+v", res)
	}

	// Inline payload/header override works on a single entry.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/replay", bytes.NewBufferString(`{"indices":[0],"override_payload":"{\"fixed\":true}","override_headers":{"env":"prod","dlq.error":"x"}}`)))
	res = ReplayResult{}
	_ = json.Unmarshal(rr.Body.Bytes(), &res)
	if res.Replayed != 1 || string(sink.written[1].Payload) != `{"fixed":true}` || sink.written[1].Headers["env"] != "prod" {
		t.Fatalf("unexpected override replay: res=%+v msg=%+v", res, sink.written[1])
	}

	// Archive replayed hides m1 from default listing.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/api/archive", bytes.NewBufferString(`{"all_replayed":true}`)))
	if rr.Code != http.StatusOK {
		t.Fatalf("archive status=%d body=%s", rr.Code, rr.Body.String())
	}
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/api/messages", nil))
	listResp.Messages = nil
	_ = json.Unmarshal(rr.Body.Bytes(), &listResp)
	if listResp.Count != 1 || listResp.Messages[0].Message.ID != "m2" {
		t.Fatalf("expected only m2 visible after archive, got %+v", listResp)
	}
}
