package dedupe

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/thehvshah97/msgbridge/core"
)

func TestDedupeDropsDuplicatesAndExpires(t *testing.T) {
	now := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	store := NewMemoryStore(2)
	store.now = func() time.Time { return now }
	tr := NewWithStore(store, time.Minute, "id")

	m := core.NewMessage("test", []byte("a"), nil)
	m.ID = "id-1"

	if out, err := tr.Apply(context.Background(), m); err != nil || len(out) != 1 {
		t.Fatalf("first message should pass: out=%+v err=%v", out, err)
	}
	if out, err := tr.Apply(context.Background(), m); err != nil || len(out) != 0 {
		t.Fatalf("duplicate should drop: out=%+v err=%v", out, err)
	}

	now = now.Add(2 * time.Minute)
	if out, err := tr.Apply(context.Background(), m); err != nil || len(out) != 1 {
		t.Fatalf("expired duplicate should pass again: out=%+v err=%v", out, err)
	}
}

func TestDedupePayloadHashAndEviction(t *testing.T) {
	tr, err := New(json.RawMessage(`{"key_source":"payload_hash","ttl":"1m","max_entries":2}`))
	if err != nil {
		t.Fatal(err)
	}

	m1 := core.NewMessage("test", []byte("p1"), nil)
	m2 := core.NewMessage("test", []byte("p2"), nil)
	m3 := core.NewMessage("test", []byte("p3"), nil)

	_, _ = tr.Apply(context.Background(), m1)
	if out, _ := tr.Apply(context.Background(), m1); len(out) != 0 {
		t.Fatal("expected duplicate payload dropped")
	}
	_, _ = tr.Apply(context.Background(), m2)
	_, _ = tr.Apply(context.Background(), m3) // evicts p1
	if out, _ := tr.Apply(context.Background(), m1); len(out) != 1 {
		t.Fatal("expected evicted p1 to pass")
	}
}

func TestNewValidation(t *testing.T) {
	if _, err := New(json.RawMessage(`{"key_source":"invalid"}`)); err == nil {
		t.Fatal("expected error for invalid key_source")
	}
}
