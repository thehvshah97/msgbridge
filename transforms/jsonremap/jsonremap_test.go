package jsonremap

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/thehvshah97/msgbridge/core"
)

func TestNewValidation(t *testing.T) {
	if _, err := New(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error for empty config")
	}
	if _, err := New(json.RawMessage(`{"fields":{"":"src"}}`)); err == nil {
		t.Fatal("expected error for empty target path")
	}
	if _, err := New(json.RawMessage(`{"headers":{"x":""}}`)); err == nil {
		t.Fatal("expected error for empty header source path")
	}
}

func TestApplyRemapSetDropHeadersAndKey(t *testing.T) {
	tr, err := New(json.RawMessage(`{
		"fields": {
			"order_id": "id",
			"buyer.name": "customer.full_name",
			"missing": "does.not.exist"
		},
		"set": {
			"meta.schema": 2
		},
		"drop": ["buyer.secret"],
		"headers": {
			"event_type": "type",
			"large_id": "id"
		},
		"key": "customer.id"
	}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg := core.NewMessage("test", []byte(`{
		"id": 9007199254740993,
		"type": "order.paid",
		"customer": {"id": 42, "full_name": "Ada Lovelace"},
		"ignored": "bye"
	}`), nil)

	out, err := tr.Apply(context.Background(), msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 message, got %d", len(out))
	}
	got := out[0]
	if got.Key != "42" {
		t.Fatalf("got Key %q, want 42", got.Key)
	}
	if got.Headers["event_type"] != "order.paid" || got.Headers["large_id"] != "9007199254740993" {
		t.Fatalf("unexpected headers: %v", got.Headers)
	}

	var parsed map[string]any
	if err := json.Unmarshal(got.Payload, &parsed); err != nil {
		t.Fatalf("invalid output json: %v", err)
	}
	if _, hasIgnored := parsed["ignored"]; hasIgnored {
		t.Fatalf("expected ignored field omitted when keep_unmapped=false: %v", parsed)
	}
	buyer := parsed["buyer"].(map[string]any)
	if buyer["name"] != "Ada Lovelace" {
		t.Fatalf("unexpected buyer: %v", buyer)
	}
	meta := parsed["meta"].(map[string]any)
	if meta["schema"] != float64(2) {
		t.Fatalf("unexpected meta: %v", meta)
	}
}

func TestApplyKeepUnmappedAndDrop(t *testing.T) {
	tr, err := New(json.RawMessage(`{
		"drop": ["secret", "nested.token"],
		"set": {"sanitized": true}
	}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	msg := core.NewMessage("test", []byte(`{"id":1,"secret":"x","nested":{"token":"t","ok":true}}`), nil)
	out, err := tr.Apply(context.Background(), msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(out[0].Payload, &parsed); err != nil {
		t.Fatal(err)
	}
	if _, ok := parsed["secret"]; ok {
		t.Fatalf("expected secret dropped: %v", parsed)
	}
	nested := parsed["nested"].(map[string]any)
	if _, ok := nested["token"]; ok {
		t.Fatalf("expected nested.token dropped: %v", nested)
	}
	if nested["ok"] != true || parsed["sanitized"] != true {
		t.Fatalf("unexpected payload: %v", parsed)
	}
}

func TestApplyRejectsInvalidJSON(t *testing.T) {
	tr, err := New(json.RawMessage(`{"set":{"v":1}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.Apply(context.Background(), core.NewMessage("test", []byte(`not-json`), nil)); err == nil {
		t.Fatal("expected error for invalid JSON")
	}
	if _, err := tr.Apply(context.Background(), core.NewMessage("test", []byte(`[1,2,3]`), nil)); err == nil {
		t.Fatal("expected error for JSON array")
	}
}
