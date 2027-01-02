package ratelimit

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/thehvshah97/msgbridge/core"
)

// Config configures token-bucket rate limiting for a transform stage.
type Config struct {
	RatePerSecond float64 `json:"rate_per_second"`
	Burst         int     `json:"burst,omitempty"`
}

// Limiter is a small, zero-dependency token-bucket rate limiter safe for concurrent use.
type Limiter struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// NewLimiter returns a Limiter allowing rate tokens/second with burst capacity.
func NewLimiter(ratePerSecond float64, burst int) *Limiter {
	if burst <= 0 {
		burst = max(int(ratePerSecond), 1)
	}
	return &Limiter{
		rate:   ratePerSecond,
		burst:  float64(burst),
		tokens: float64(burst),
		last:   time.Now(),
	}
}

// Wait blocks until a token is available or ctx is canceled.
func (l *Limiter) Wait(ctx context.Context) error {
	if l == nil || l.rate <= 0 {
		return nil
	}
	for {
		l.mu.Lock()
		now := time.Now()
		elapsed := now.Sub(l.last).Seconds()
		l.last = now
		l.tokens = min(l.burst, l.tokens+elapsed*l.rate)
		if l.tokens >= 1 {
			l.tokens--
			l.mu.Unlock()
			return nil
		}
		waitDur := time.Duration(((1 - l.tokens) / l.rate) * float64(time.Second))
		l.mu.Unlock()

		if waitDur <= 0 {
			waitDur = time.Millisecond
		}
		timer := time.NewTimer(waitDur)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

// Transform throttles messages passing through a pipeline using a token bucket.
type Transform struct {
	limiter *Limiter
}

// New constructs a rate_limit Transform from raw JSON config.
func New(raw json.RawMessage) (core.Transform, error) {
	var cfg Config
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("rate_limit config: %w", err)
		}
	}
	if cfg.RatePerSecond <= 0 {
		return nil, fmt.Errorf("rate_limit config: rate_per_second must be > 0")
	}
	if cfg.Burst < 0 {
		return nil, fmt.Errorf("rate_limit config: burst must be >= 0")
	}
	return &Transform{limiter: NewLimiter(cfg.RatePerSecond, cfg.Burst)}, nil
}

func (t *Transform) Apply(ctx context.Context, msg core.Message) ([]core.Message, error) {
	if err := t.limiter.Wait(ctx); err != nil {
		return nil, fmt.Errorf("rate_limit: %w", err)
	}
	return []core.Message{msg}, nil
}
