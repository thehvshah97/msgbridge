package route

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/thehvshah97/msgbridge/core"
)

const defaultRouteHeader = "route"

// Config assigns a routing header based on a JSON payload field or message header.
type Config struct {
	Field         string            `json:"field,omitempty"`
	SourceHeader  string            `json:"source_header,omitempty"`
	Header        string            `json:"header,omitempty"`
	Rules         map[string]string `json:"rules"`
	Default       string            `json:"default,omitempty"`
	DropUnmatched bool              `json:"drop_unmatched,omitempty"`
}

// Transform evaluates routing rules and sets the target header on matching messages.
type Transform struct {
	cfg Config
}

// New constructs a route Transform from raw JSON config.
func New(raw json.RawMessage) (core.Transform, error) {
	var cfg Config
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("route config: %w", err)
		}
	}
	hasField := cfg.Field != ""
	hasSrcHeader := cfg.SourceHeader != ""
	if hasField == hasSrcHeader {
		return nil, fmt.Errorf("route config: specify exactly one of field or source_header")
	}
	if len(cfg.Rules) == 0 {
		return nil, fmt.Errorf("route config: rules must not be empty")
	}
	if cfg.Header == "" {
		cfg.Header = defaultRouteHeader
	}
	return &Transform{cfg: cfg}, nil
}

func (t *Transform) Apply(_ context.Context, msg core.Message) ([]core.Message, error) {
	var (
		val   string
		found bool
	)

	if t.cfg.SourceHeader != "" {
		val, found = msg.Headers[t.cfg.SourceHeader]
	} else {
		dec := json.NewDecoder(bytes.NewReader(msg.Payload))
		dec.UseNumber()
		var obj map[string]any
		if err := dec.Decode(&obj); err != nil || obj == nil {
			return nil, fmt.Errorf("route: payload is not a valid JSON object")
		}
		if rawVal, ok := getPath(obj, t.cfg.Field); ok {
			val, found = scalarString(rawVal)
		}
	}

	label := ""
	if found {
		label = t.cfg.Rules[val]
	}
	if label == "" {
		if t.cfg.Default != "" {
			label = t.cfg.Default
		} else if t.cfg.DropUnmatched {
			return nil, nil
		} else {
			return []core.Message{msg}, nil
		}
	}

	out := msg.Clone()
	if out.Headers == nil {
		out.Headers = make(map[string]string)
	}
	out.Headers[t.cfg.Header] = label
	return []core.Message{out}, nil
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
