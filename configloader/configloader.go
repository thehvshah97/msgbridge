package configloader

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/thehvshah97/msgbridge/core"
	"gopkg.in/yaml.v3"
)

// Load reads a pipeline configuration file in JSON (.json) or YAML (.yaml, .yml).
// Converting YAML to JSON keeps core strictly zero-dependency and reuses core validation.
func Load(path string) (core.PipelineConfig, error) {
	ext := strings.ToLower(filepath.Ext(path))
	if ext != ".yaml" && ext != ".yml" {
		return core.LoadPipelineConfig(path)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return core.PipelineConfig{}, fmt.Errorf("read config %q: %w", path, err)
	}

	cfg, err := ParseYAML(data)
	if err != nil {
		return core.PipelineConfig{}, fmt.Errorf("parse config %q: %w", path, err)
	}
	return cfg, nil
}

// ParseYAML converts YAML pipeline config bytes to JSON and delegates to core.ParsePipelineConfig.
func ParseYAML(data []byte) (core.PipelineConfig, error) {
	var raw any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return core.PipelineConfig{}, fmt.Errorf("decode yaml: %w", err)
	}

	normalized := normalizeYAML(raw)
	jsonBytes, err := json.Marshal(normalized)
	if err != nil {
		return core.PipelineConfig{}, fmt.Errorf("encode yaml as json: %w", err)
	}
	return core.ParsePipelineConfig(jsonBytes)
}

func normalizeYAML(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeYAML(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[fmt.Sprint(k)] = normalizeYAML(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = normalizeYAML(val)
		}
		return out
	default:
		return v
	}
}
