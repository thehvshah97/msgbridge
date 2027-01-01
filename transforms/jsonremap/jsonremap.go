package jsonremap

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/thehvshah97/msgbridge/core"
)

// Config defines how a JSON object message payload is remapped and enriched.
// All path fields use dot-notation (e.g. "customer.id").
type Config struct {
	Fields       map[string]string `json:"fields,omitempty"`
	Set          map[string]any    `json:"set,omitempty"`
	Drop         []string          `json:"drop,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	Key          string            `json:"key,omitempty"`
	KeepUnmapped bool              `json:"keep_unmapped,omitempty"`
}

// Transform remaps JSON object payloads and optionally promotes fields to Key/Headers.
type Transform struct {
	cfg Config
}

// New constructs a json_remap Transform from raw JSON config.
func New(raw json.RawMessage) (core.Transform, error) {
	var cfg Config
	if len(raw) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&cfg); err != nil {
			return nil, fmt.Errorf("json_remap config: %w", err)
		}
	}
	if len(cfg.Fields) == 0 && len(cfg.Set) == 0 && len(cfg.Drop) == 0 && len(cfg.Headers) == 0 && cfg.Key == "" {
		return nil, fmt.Errorf("json_remap config: at least one of fields, set, drop, headers, or key is required")
	}
	for dst, src := range cfg.Fields {
		if dst == "" || src == "" {
			return nil, fmt.Errorf("json_remap config: fields entries must have non-empty target and source paths")
		}
	}
	for h, src := range cfg.Headers {
		if h == "" || src == "" {
			return nil, fmt.Errorf("json_remap config: headers entries must have non-empty header name and source path")
		}
	}
	return &Transform{cfg: cfg}, nil
}

func (t *Transform) Apply(_ context.Context, msg core.Message) ([]core.Message, error) {
	srcObj, err := decodeObject(msg.Payload)
	if err != nil {
		return nil, fmt.Errorf("json_remap: %w", err)
	}

	out := msg.Clone()
	if out.Headers == nil {
		out.Headers = make(map[string]string)
	}

	var dstObj map[string]any
	if t.cfg.KeepUnmapped || len(t.cfg.Fields) == 0 {
		dstObj = cloneMap(srcObj)
	} else {
		dstObj = make(map[string]any, len(t.cfg.Fields)+len(t.cfg.Set))
	}

	for dst, src := range t.cfg.Fields {
		if val, ok := getPath(srcObj, src); ok {
			setPath(dstObj, dst, cloneValue(val))
		}
	}
	for dst, val := range t.cfg.Set {
		setPath(dstObj, dst, cloneValue(val))
	}
	for _, path := range t.cfg.Drop {
		deletePath(dstObj, path)
	}

	for header, src := range t.cfg.Headers {
		if val, ok := getPath(srcObj, src); ok {
			if s, ok := scalarString(val); ok {
				out.Headers[header] = s
			}
		}
	}
	if t.cfg.Key != "" {
		if val, ok := getPath(srcObj, t.cfg.Key); ok {
			if s, ok := scalarString(val); ok {
				out.Key = s
			}
		}
	}

	encoded, err := json.Marshal(dstObj)
	if err != nil {
		return nil, fmt.Errorf("json_remap marshal: %w", err)
	}
	out.Payload = encoded
	return []core.Message{out}, nil
}

func decodeObject(data []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, fmt.Errorf("payload is not a valid JSON object: %w", err)
	}
	if obj == nil {
		return nil, fmt.Errorf("payload must be a JSON object")
	}
	return obj, nil
}

func getPath(root map[string]any, path string) (any, bool) {
	parts := strings.Split(path, ".")
	var cur any = root
	for _, p := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		v, exists := m[p]
		if !exists {
			return nil, false
		}
		cur = v
	}
	return cur, true
}

func setPath(root map[string]any, path string, val any) {
	parts := strings.Split(path, ".")
	cur := root
	for i := 0; i < len(parts)-1; i++ {
		next, ok := cur[parts[i]].(map[string]any)
		if !ok {
			next = make(map[string]any)
			cur[parts[i]] = next
		}
		cur = next
	}
	cur[parts[len(parts)-1]] = val
}

func deletePath(root map[string]any, path string) {
	parts := strings.Split(path, ".")
	cur := root
	for i := 0; i < len(parts)-1; i++ {
		next, ok := cur[parts[i]].(map[string]any)
		if !ok {
			return
		}
		cur = next
	}
	delete(cur, parts[len(parts)-1])
}

func scalarString(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case bool:
		return strconv.FormatBool(x), true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	default:
		return "", false
	}
}

func cloneMap(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMap(x)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = cloneValue(item)
		}
		return out
	default:
		return v
	}
}
