package contains

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/thehvshah97/msgbridge/core"
)

func TestNewValidation(t *testing.T) {
	if _, err := New(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error when substring is empty")
	}
}

func TestApplyMatchesAndDrops(t *testing.T) {
	tr, err := New(json.RawMessage(`{"substring":"error"}`))
	if err != nil {
		t.Fatal(err)
	}

	out, err := tr.Apply(context.Background(), core.NewMessage("test", []byte("error: timeout"), nil))
	if err != nil || len(out) != 1 {
		t.Fatalf("expected match, got out=%+v err=%v", out, err)
	}

	out, err = tr.Apply(context.Background(), core.NewMessage("test", []byte("info: ok"), nil))
	if err != nil || len(out) != 0 {
		t.Fatalf("expected drop, got out=%+v err=%v", out, err)
	}
}
