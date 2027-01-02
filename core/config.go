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

// BatchConfig configures optional micro-batching before writing to a BatchSink.
type BatchConfig struct {
	Size          int      `json:"size,omitempty"`
	FlushInterval Duration `json:"flush_interval,omitempty"`
}

// NamedSinkConfig represents one sink entry in a multi-sink fan-out pipeline.
// When When is empty, the sink receives every message (broadcast fan-out).
// When When is set, the sink receives only messages whose Headers match all key/value pairs.
type NamedSinkConfig struct {
	Name   string            `json:"name,omitempty"`
	Type   string            `json:"type"`
	When   map[string]string `json:"when,omitempty"`
	Config json.RawMessage   `json:"config,omitempty"`
}

// ComponentConfig represents one plugin block in a pipeline configuration.
type ComponentConfig struct {
	Type   string          `json:"type"`
	Config json.RawMessage `json:"config,omitempty"`
}

// PipelineConfig defines a Source -> Transforms -> Sink (or fan-out Sinks) flow,
// with optional reliability and batching settings.
type PipelineConfig struct {
	Name            string            `json:"name"`
	Source          ComponentConfig   `json:"source"`
	Transforms      []ComponentConfig `json:"transforms,omitempty"`
	Sink            ComponentConfig   `json:"sink,omitempty"`
	Sinks           []NamedSinkConfig `json:"sinks,omitempty"`
	DLQ             *ComponentConfig  `json:"dlq,omitempty"`
	Retry           RetryConfig       `json:"retry,omitempty"`
	Batch           BatchConfig       `json:"batch,omitempty"`
	Concurrency     int               `json:"concurrency,omitempty"`
	BufferSize      int               `json:"buffer_size,omitempty"`
	ShutdownTimeout Duration          `json:"shutdown_timeout,omitempty"`
}

// MultiPipelineConfig allows defining multiple named pipelines in a single config file.
type MultiPipelineConfig struct {
	Pipelines []PipelineConfig `json:"pipelines"`
}

// LoadPipelineConfig reads and parses a JSON pipeline config file.
// Core stays zero-dependency; use configloader.Load for YAML + JSON support.
func LoadPipelineConfig(path string) (PipelineConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return PipelineConfig{}, fmt.Errorf("read config %q: %w", path, err)
	}

	cfg, err := ParsePipelineConfig(data)
	if err != nil {
		return PipelineConfig{}, fmt.Errorf("parse config %q: %w", path, err)
	}
	return cfg, nil
}

// ParsePipelineConfig unmarshals, defaults, and validates JSON pipeline config bytes.
func ParsePipelineConfig(data []byte) (PipelineConfig, error) {
	var cfg PipelineConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return PipelineConfig{}, err
	}

	if cfg.Name == "" {
		cfg.Name = "default"
	}
	if err := cfg.Validate(); err != nil {
		return PipelineConfig{}, err
	}

	return cfg, nil
}

// Validate checks required fields and reliability/batching constraints.
func (c PipelineConfig) Validate() error {
	if c.Source.Type == "" {
		return fmt.Errorf("pipeline %q: source.type is required", c.Name)
	}
	hasSink := c.Sink.Type != ""
	hasSinks := len(c.Sinks) > 0
	if !hasSink && !hasSinks {
		return fmt.Errorf("pipeline %q: sink or sinks is required", c.Name)
	}
	if hasSink && hasSinks {
		return fmt.Errorf("pipeline %q: specify either sink or sinks, not both", c.Name)
	}
	seenNames := make(map[string]bool, len(c.Sinks))
	for i, s := range c.Sinks {
		if s.Type == "" {
			return fmt.Errorf("pipeline %q: sinks[%d].type is required", c.Name, i)
		}
		if s.Name != "" {
			if seenNames[s.Name] {
				return fmt.Errorf("pipeline %q: duplicate sink name %q", c.Name, s.Name)
			}
			seenNames[s.Name] = true
		}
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
	if c.Batch.Size < 0 {
		return fmt.Errorf("pipeline %q: batch.size must be >= 0", c.Name)
	}
	if c.Batch.FlushInterval < 0 {
		return fmt.Errorf("pipeline %q: batch.flush_interval must be >= 0", c.Name)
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
