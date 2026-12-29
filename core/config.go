package core

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Duration wraps time.Duration so pipeline configs can use human-readable JSON
// strings such as "200ms" or "30s".
type Duration time.Duration

// Duration returns the underlying time.Duration value.
func (d Duration) Duration() time.Duration { return time.Duration(d) }

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string (e.g. \"200ms\", \"5s\"): %w", err)
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}

// RetryConfig configures exponential backoff with jitter for transform and sink errors.
type RetryConfig struct {
	MaxAttempts  int      `json:"max_attempts,omitempty"`
	InitialDelay Duration `json:"initial_delay,omitempty"`
	MaxDelay     Duration `json:"max_delay,omitempty"`
}

// ComponentConfig represents one plugin block in a pipeline configuration.
type ComponentConfig struct {
	Type   string          `json:"type"`
	Config json.RawMessage `json:"config,omitempty"`
}

// PipelineConfig defines a single Source -> Transforms -> Sink flow, with
// optional reliability settings for retries, DLQ, bounded concurrency, and graceful drain.
type PipelineConfig struct {
	Name            string            `json:"name"`
	Source          ComponentConfig   `json:"source"`
	Transforms      []ComponentConfig `json:"transforms,omitempty"`
	Sink            ComponentConfig   `json:"sink"`
	DLQ             *ComponentConfig  `json:"dlq,omitempty"`
	Retry           RetryConfig       `json:"retry,omitempty"`
	Concurrency     int               `json:"concurrency,omitempty"`
	BufferSize      int               `json:"buffer_size,omitempty"`
	ShutdownTimeout Duration          `json:"shutdown_timeout,omitempty"`
}

// LoadPipelineConfig reads and parses a JSON pipeline config file.
// We start with JSON to keep core zero-dependency; YAML can be added later.
func LoadPipelineConfig(path string) (PipelineConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return PipelineConfig{}, fmt.Errorf("read config %q: %w", path, err)
	}

	var cfg PipelineConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return PipelineConfig{}, fmt.Errorf("parse config %q: %w", path, err)
	}

	if cfg.Name == "" {
		cfg.Name = "default"
	}
	if err := cfg.Validate(); err != nil {
		return PipelineConfig{}, err
	}

	return cfg, nil
}

// Validate checks required fields and Phase 3 reliability constraints.
func (c PipelineConfig) Validate() error {
	if c.Source.Type == "" {
		return fmt.Errorf("pipeline %q: source.type is required", c.Name)
	}
	if c.Sink.Type == "" {
		return fmt.Errorf("pipeline %q: sink.type is required", c.Name)
	}
	if c.DLQ != nil && c.DLQ.Type == "" {
		return fmt.Errorf("pipeline %q: dlq.type is required when dlq is set", c.Name)
	}
	if c.Retry.MaxAttempts < 0 {
		return fmt.Errorf("pipeline %q: retry.max_attempts must be >= 0", c.Name)
	}
	if c.Retry.InitialDelay < 0 {
		return fmt.Errorf("pipeline %q: retry.initial_delay must be >= 0", c.Name)
	}
	if c.Retry.MaxDelay < 0 {
		return fmt.Errorf("pipeline %q: retry.max_delay must be >= 0", c.Name)
	}
	if c.Retry.InitialDelay > 0 && c.Retry.MaxDelay > 0 && c.Retry.MaxDelay < c.Retry.InitialDelay {
		return fmt.Errorf("pipeline %q: retry.max_delay must be >= retry.initial_delay", c.Name)
	}
	if c.Concurrency < 0 {
		return fmt.Errorf("pipeline %q: concurrency must be >= 0", c.Name)
	}
	if c.BufferSize < 0 {
		return fmt.Errorf("pipeline %q: buffer_size must be >= 0", c.Name)
	}
	if c.ShutdownTimeout < 0 {
		return fmt.Errorf("pipeline %q: shutdown_timeout must be >= 0", c.Name)
	}
	return nil
}
