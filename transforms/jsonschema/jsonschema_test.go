package jsonschema

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/thehvshah97/msgbridge/core"
)

func TestJSONSchemaValidation(t *testing.T) {
	tr, err := New(json.RawMessage(`{
		"schema": {
			"type": "object",
			"required": ["id", "status"],
			"additionalProperties": false,
			"properties": {
				"id": {"type": "integer", "minimum": 1},
				"status": {"type": "string", "enum": ["paid", "failed"]},
				"code": {"type": "string", "pattern": "^ORD-[0-9]+$"}
			}
		}
	}`))
	if err != nil {
		t.Fatal(err)
	}

	okMsg := core.NewMessage("test", []byte(`{"id":42,"status":"paid","code":"ORD-100"}`), nil)
	if out, err := tr.Apply(context.Background(), okMsg); err != nil || len(out) != 1 {
		t.Fatalf("expected valid payload to pass, got out=%+v err=%v", out, err)
	}

	badCases := []string{
		`not-json`,
		`{"status":"paid"}`,
		`{"id":0,"status":"paid"}`,
		`{"id":1,"status":"pending"}`,
		`{"id":1,"status":"paid","extra":true}`,
		`{"id":1,"status":"paid","code":"BAD"}`,
	}
	for _, body := range badCases {
		if _, err := tr.Apply(context.Background(), core.NewMessage("test", []byte(body), nil)); err == nil {
			t.Fatalf("expected validation error for %s", body)
		}
	}
}
