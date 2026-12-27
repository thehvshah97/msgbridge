package contains

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/thehvshah97/msgbridge/core"
)

// Config specifies the substring a message payload must contain to pass through.
type Config struct {
	Substring string `json:"substring"`
}

// Transform drops messages whose payload does not contain Substring.
type Transform struct {
	needle []byte
}

// New constructs a contains filter Transform from raw JSON config.
func New(raw json.RawMessage) (core.Transform, error) {
	var cfg Config
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("contains config: %w", err)
		}
	}
	if cfg.Substring == "" {
		return nil, fmt.Errorf("contains config: substring is required")
	}
	return &Transform{needle: []byte(cfg.Substring)}, nil
}

func (t *Transform) Apply(_ context.Context, msg core.Message) ([]core.Message, error) {
	if bytes.Contains(msg.Payload, t.needle) {
		return []core.Message{msg}, nil
	}
	return nil, nil
}
