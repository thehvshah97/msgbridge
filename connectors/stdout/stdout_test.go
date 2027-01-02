package stdout

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/thehvshah97/msgbridge/core"
)

func TestNewSinkValidation(t *testing.T) {
	if _, err := NewSink(json.RawMessage(`{"format":"yaml"}`)); err == nil {
		t.Fatal("expected error for unsupported format")
	}
	s, err := NewSink(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSinkWriteRawAndJSON(t *testing.T) {
	var rawBuf bytes.Buffer
	rawSink := &Sink{out: &rawBuf, format: "raw"}
	msg := core.NewMessage("test", []byte("hello"), nil)
	msg.ID = "m1"
	if err := rawSink.Write(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if rawBuf.String() != "hello\n" {
		t.Fatalf("got %q, want hello\\n", rawBuf.String())
	}

	var jsonBuf bytes.Buffer
	jsonSink := &Sink{out: &jsonBuf, format: "json"}
	if err := jsonSink.Write(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	var decoded core.Message
	if err := json.Unmarshal([]byte(strings.TrimSpace(jsonBuf.String())), &decoded); err != nil {
		t.Fatalf("invalid json output: %v", err)
	}
	if decoded.ID != "m1" || string(decoded.Payload) != "hello" {
		t.Fatalf("unexpected decoded msg: %+v", decoded)
	}
}
