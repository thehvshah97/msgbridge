package configloader

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/thehvshah97/msgbridge/core"
	"gopkg.in/yaml.v3"
)

var envVarRe = regexp.MustCompile(`\$\$|\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

// ExpandEnv expands ${VAR} and ${VAR:-default} placeholders using os.Getenv.
// Literal $$ is unescaped to $.
func ExpandEnv(data []byte) []byte {
	return envVarRe.ReplaceAllFunc(data, func(match []byte) []byte {
		s := string(match)
		if s == "$$" {
			return []byte("$")
		}
		sub := envVarRe.FindStringSubmatch(s)
		name := sub[1]
		def := sub[2]
		if val, ok := os.LookupEnv(name); ok && val != "" {
			return []byte(val)
		}
		return []byte(def)
	})
}

func readNormalizedJSON(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	expanded := ExpandEnv(data)

	ext := strings.ToLower(filepath.Ext(path))
	if ext != ".yaml" && ext != ".yml" {
		return expanded, nil
	}

	var raw any
	if err := yaml.Unmarshal(expanded, &raw); err != nil {
		return nil, fmt.Errorf("decode yaml %q: %w", path, err)
	}
	jsonBytes, err := json.Marshal(normalizeYAML(raw))
	if err != nil {
		return nil, fmt.Errorf("encode yaml %q as json: %w", path, err)
	}
	return jsonBytes, nil
}

// Load reads a single pipeline configuration file in JSON (.json) or YAML (.yaml, .yml)
// with ${VAR} / ${VAR:-default} environment variable interpolation.
func Load(path string) (core.PipelineConfig, error) {
	jsonBytes, err := readNormalizedJSON(path)
	if err != nil {
		return core.PipelineConfig{}, err
	}
	cfg, err := core.ParsePipelineConfig(jsonBytes)
	if err != nil {
		return core.PipelineConfig{}, fmt.Errorf("parse config %q: %w", path, err)
	}
	return cfg, nil
}

// LoadMulti loads either a multi-pipeline config ({"pipelines": [...]}) or a
// single-pipeline config (returned as a 1-element slice).
func LoadMulti(path string) ([]core.PipelineConfig, error) {
	jsonBytes, err := readNormalizedJSON(path)
	if err != nil {
		return nil, err
	}

	var probe struct {
		Pipelines []json.RawMessage `json:"pipelines"`
	}
	if err := json.Unmarshal(jsonBytes, &probe); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}

	if len(probe.Pipelines) == 0 {
		cfg, err := core.ParsePipelineConfig(jsonBytes)
		if err != nil {
			return nil, fmt.Errorf("parse config %q: %w", path, err)
		}
		return []core.PipelineConfig{cfg}, nil
	}

	cfgs := make([]core.PipelineConfig, 0, len(probe.Pipelines))
	seen := make(map[string]bool, len(probe.Pipelines))
	for i, raw := range probe.Pipelines {
		cfg, err := core.ParsePipelineConfig(raw)
		if err != nil {
			return nil, fmt.Errorf("parse config %q pipelines[%d]: %w", path, i, err)
		}
		if seen[cfg.Name] {
			return nil, fmt.Errorf("parse config %q: duplicate pipeline name %q", path, cfg.Name)
		}
		seen[cfg.Name] = true
		cfgs = append(cfgs, cfg)
	}
	return cfgs, nil
}

// ParseYAML converts YAML pipeline config bytes to JSON and delegates to core.ParsePipelineConfig.
func ParseYAML(data []byte) (core.PipelineConfig, error) {
	var raw any
	if err := yaml.Unmarshal(ExpandEnv(data), &raw); err != nil {
		return core.PipelineConfig{}, fmt.Errorf("decode yaml: %w", err)
	}

	jsonBytes, err := json.Marshal(normalizeYAML(raw))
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
