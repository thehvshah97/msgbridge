package core

import (
	"encoding/json"
	"fmt"
	"os"
)

// ComponentConfig represents one plugin block in a pipeline configuration.
type ComponentConfig struct {
	Type   string          `json:"type"`
	Config json.RawMessage `json:"config,omitempty"`
}

// PipelineConfig defines a single Source -> Transforms -> Sink flow.
type PipelineConfig struct {
	Name       string            `json:"name"`
	Source     ComponentConfig   `json:"source"`
	Transforms []ComponentConfig `json:"transforms,omitempty"`
	Sink       ComponentConfig   `json:"sink"`
}

// LoadPipelineConfig reads and parses a JSON pipeline config file.
// We start with JSON to keep Phase 1 zero-dependency; YAML can be added later.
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
	if cfg.Source.Type == "" {
		return PipelineConfig{}, fmt.Errorf("pipeline %q: source.type is required", cfg.Name)
	}
	if cfg.Sink.Type == "" {
		return PipelineConfig{}, fmt.Errorf("pipeline %q: sink.type is required", cfg.Name)
	}

	return cfg, nil
}
