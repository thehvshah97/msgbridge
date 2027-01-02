package ratelimit

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/thehvshah97/msgbridge/core"
)

func TestRateLimitValidationAndThrottling(t *testing.T) {
	if _, err := New(json.RawMessage(`{"rate_per_second":0}`)); err == nil {
		t.Fatal("expected error for non-positive rate")
	}

	tr, err := New(json.RawMessage(`{"rate_per_second":50,"burst":1}`))
	if err != nil {
		t.Fatal(err)
	}
	msg := core.NewMessage("test", []byte("x"), nil)

	start := time.Now()
	for range 3 {
		if _, err := tr.Apply(context.Background(), msg); err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("expected throttling delay >= 30ms for 3 msgs at 50/s burst 1, got %v", elapsed)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	lim := NewLimiter(1, 1)
	_ = lim.Wait(context.Background()) // consume burst token
	if err := lim.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
