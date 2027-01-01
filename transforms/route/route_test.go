package route

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/thehvshah97/msgbridge/core"
)

func TestNewValidation(t *testing.T) {
	if _, err := New(json.RawMessage(`{"rules":{"a":"b"}}`)); err == nil {
		t.Fatal("expected error when neither field nor source_header is set")
	}
	if _, err := New(json.RawMessage(`{"field":"a","source_header":"b","rules":{"x":"y"}}`)); err == nil {
		t.Fatal("expected error when both field and source_header are set")
	}
	if _, err := New(json.RawMessage(`{"field":"a","rules":{}}`)); err == nil {
		t.Fatal("expected error when rules is empty")
	}
}

func TestRouteByJSONFieldWithDefaultAndDrop(t *testing.T) {
	tr, err := New(json.RawMessage(`{
		"field": "order.status",
		"rules": {
			"paid": "billing",
			"failed": "alerts"
		},
		"default": "archive"
	}`))
	if err != nil {
		t.Fatal(err)
	}

	out, err := tr.Apply(context.Background(), core.NewMessage("test", []byte(`{"order":{"status":"paid"}}`), nil))
	if err != nil || len(out) != 1 || out[0].Headers["route"] != "billing" {
		t.Fatalf("unexpected paid result: out=%+v err=%v", out, err)
	}

	out, err = tr.Apply(context.Background(), core.NewMessage("test", []byte(`{"order":{"status":"unknown"}}`), nil))
	if err != nil || len(out) != 1 || out[0].Headers["route"] != "archive" {
		t.Fatalf("unexpected default result: out=%+v err=%v", out, err)
	}

	dropper, err := New(json.RawMessage(`{
		"source_header": "env",
		"header": "dest",
		"rules": {"prod": "live"},
		"drop_unmatched": true
	}`))
	if err != nil {
		t.Fatal(err)
	}
	m := core.NewMessage("test", []byte("x"), nil)
	m.Headers["env"] = "dev"
	out, err = dropper.Apply(context.Background(), m)
	if err != nil || len(out) != 0 {
		t.Fatalf("expected unmatched message dropped, got out=%+v err=%v", out, err)
	}

	m.Headers["env"] = "prod"
	out, err = dropper.Apply(context.Background(), m)
	if err != nil || len(out) != 1 || out[0].Headers["dest"] != "live" {
		t.Fatalf("expected matched header dest=live, got out=%+v err=%v", out, err)
	}
}
