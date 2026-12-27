package core

import (
	"maps"
	"time"
)

// AckFunc tells the Source whether downstream processing succeeded.
// Pass nil on success (e.g., commit Kafka offset / delete SQS message),
// or a non-nil error on failure.
type AckFunc func(err error)

// Message is the canonical internal envelope shared across all connectors.
// Broker-specific SDK types must never leak past their own connector package.
type Message struct {
	ID        string            `json:"id"`
	Key       string            `json:"key,omitempty"`
	Source    string            `json:"source,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
	Headers   map[string]string `json:"headers,omitempty"`
	Payload   []byte            `json:"payload"`

	// Ack is unexported from JSON so it is only used in-memory for delivery guarantees.
	Ack AckFunc `json:"-"`
}

// NewMessage constructs a Message with sensible defaults.
func NewMessage(source string, payload []byte, ack AckFunc) Message {
	return Message{
		Source:    source,
		Timestamp: time.Now().UTC(),
		Headers:   make(map[string]string),
		Payload:   payload,
		Ack:       ack,
	}
}

// Complete invokes Ack safely if one is attached.
func (m Message) Complete(err error) {
	if m.Ack != nil {
		m.Ack(err)
	}
}

// Clone returns a copy of the Message with copied Headers and Payload slices.
// Useful in transforms that duplicate or modify a message without mutating the original.
func (m Message) Clone() Message {
	cp := m
	if m.Headers != nil {
		cp.Headers = maps.Clone(m.Headers)
	}
	if m.Payload != nil {
		cp.Payload = append([]byte(nil), m.Payload...)
	}
	return cp
}
