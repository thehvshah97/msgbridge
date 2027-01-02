package jsonschema

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"

	"github.com/thehvshah97/msgbridge/core"
)

// Schema is a focused, zero-dependency JSON Schema subset for event validation.
type Schema struct {
	Type                 string             `json:"type,omitempty"`
	Required             []string           `json:"required,omitempty"`
	Properties           map[string]*Schema `json:"properties,omitempty"`
	Items                *Schema            `json:"items,omitempty"`
	Enum                 []any              `json:"enum,omitempty"`
	Minimum              *float64           `json:"minimum,omitempty"`
	Maximum              *float64           `json:"maximum,omitempty"`
	MinLength            *int               `json:"minLength,omitempty"`
	MaxLength            *int               `json:"maxLength,omitempty"`
	Pattern              string             `json:"pattern,omitempty"`
	AdditionalProperties *bool              `json:"additionalProperties,omitempty"`

	re *regexp.Regexp
}

// Config wraps the JSON Schema used to validate incoming message payloads.
type Config struct {
	Schema Schema `json:"schema"`
}

// Transform validates JSON payloads against Schema, returning an error on mismatch
// so pipelines can route invalid events to the DLQ.
type Transform struct {
	schema *Schema
}

// New constructs a json_schema validation Transform from raw JSON config.
func New(raw json.RawMessage) (core.Transform, error) {
	var cfg Config
	if len(raw) == 0 {
		return nil, fmt.Errorf("json_schema config: schema is required")
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("json_schema config: %w", err)
	}
	if err := compile(&cfg.Schema); err != nil {
		return nil, fmt.Errorf("json_schema config: %w", err)
	}
	return &Transform{schema: &cfg.Schema}, nil
}

func compile(s *Schema) error {
	if s.Pattern != "" {
		re, err := regexp.Compile(s.Pattern)
		if err != nil {
			return fmt.Errorf("invalid pattern %q: %w", s.Pattern, err)
		}
		s.re = re
	}
	for _, prop := range s.Properties {
		if err := compile(prop); err != nil {
			return err
		}
	}
	if s.Items != nil {
		return compile(s.Items)
	}
	return nil
}

func (t *Transform) Apply(_ context.Context, msg core.Message) ([]core.Message, error) {
	dec := json.NewDecoder(bytes.NewReader(msg.Payload))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return nil, fmt.Errorf("json_schema: invalid json payload: %w", err)
	}
	if err := validate(t.schema, val, "$"); err != nil {
		return nil, fmt.Errorf("json_schema: %w", err)
	}
	return []core.Message{msg}, nil
}

func validate(s *Schema, val any, path string) error {
	if len(s.Enum) > 0 {
		matched := false
		for _, allowed := range s.Enum {
			if jsonEqual(val, allowed) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%s: value %v is not in enum", path, val)
		}
	}

	if s.Type != "" && !matchesType(s.Type, val) {
		return fmt.Errorf("%s: expected type %s, got %s", path, s.Type, jsonType(val))
	}

	switch v := val.(type) {
	case string:
		if s.MinLength != nil && len(v) < *s.MinLength {
			return fmt.Errorf("%s: length %d < minLength %d", path, len(v), *s.MinLength)
		}
		if s.MaxLength != nil && len(v) > *s.MaxLength {
			return fmt.Errorf("%s: length %d > maxLength %d", path, len(v), *s.MaxLength)
		}
		if s.re != nil && !s.re.MatchString(v) {
			return fmt.Errorf("%s: %q does not match pattern %q", path, v, s.Pattern)
		}
	case json.Number:
		f, err := v.Float64()
		if err != nil {
			return fmt.Errorf("%s: invalid number %q", path, v.String())
		}
		if s.Minimum != nil && f < *s.Minimum {
			return fmt.Errorf("%s: %v < minimum %v", path, f, *s.Minimum)
		}
		if s.Maximum != nil && f > *s.Maximum {
			return fmt.Errorf("%s: %v > maximum %v", path, f, *s.Maximum)
		}
	case map[string]any:
		for _, req := range s.Required {
			if _, ok := v[req]; !ok {
				return fmt.Errorf("%s: missing required field %q", path, req)
			}
		}
		for k, propVal := range v {
			if propSchema, ok := s.Properties[k]; ok {
				if err := validate(propSchema, propVal, path+"."+k); err != nil {
					return err
				}
			} else if s.AdditionalProperties != nil && !*s.AdditionalProperties {
				return fmt.Errorf("%s: unexpected field %q", path, k)
			}
		}
	case []any:
		if s.Items != nil {
			for i, item := range v {
				if err := validate(s.Items, item, fmt.Sprintf("%s[%d]", path, i)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func matchesType(want string, val any) bool {
	if want == "integer" {
		if n, ok := val.(json.Number); ok {
			_, err := n.Int64()
			return err == nil
		}
		return false
	}
	return jsonType(val) == want
}

func jsonType(val any) string {
	switch val.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case json.Number, float64:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	default:
		return "unknown"
	}
}

func jsonEqual(a, b any) bool {
	ba, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	return errA == nil && errB == nil && slices.Equal(ba, bb)
}
