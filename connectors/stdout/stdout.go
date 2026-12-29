package stdout

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/thehvshah97/msgbridge/core"
)

// Config controls how messages are printed to stdout.
type Config struct {
	// Format is "raw" (default) or "json" (lossless JSONL envelope).
	Format string `json:"format"`
}

// Sink writes messages line-by-line to standard output.
// Safe for concurrent Write calls from multiple pipeline workers.
type Sink struct {
	mu     sync.Mutex
	out    io.Writer
	format string
}

// NewSink creates a stdout Sink from raw JSON config.
func NewSink(raw json.RawMessage) (core.Sink, error) {
	var cfg Config
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("stdout config: %w", err)
		}
	}
	if cfg.Format == "" {
		cfg.Format = "raw"
	}
	if cfg.Format != "raw" && cfg.Format != "json" {
		return nil, fmt.Errorf("stdout config: unsupported format %q (use \"raw\" or \"json\")", cfg.Format)
	}
	return &Sink{out: os.Stdout, format: cfg.Format}, nil
}

func (s *Sink) Write(_ context.Context, msg core.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.format == "json" {
		b, err := json.Marshal(msg)
		if err != nil {
			return fmt.Errorf("marshal message: %w", err)
		}
		_, err = fmt.Fprintf(s.out, "%s\n", b)
		return err
	}
	_, err := fmt.Fprintf(s.out, "%s\n", msg.Payload)
	return err
}

func (s *Sink) Close() error {
	return nil
}
