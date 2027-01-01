package core

import "context"

// Source reads messages from an upstream system (Kafka, SQS, RabbitMQ, stdin, etc.).
// When the source has no more messages to read (finite streams like stdin or a file),
// Read must return io.EOF.
type Source interface {
	Read(ctx context.Context) (Message, error)
	Close() error
}

// Sink writes messages to a downstream system (SQS, Kafka, stdout, file, etc.).
type Sink interface {
	Write(ctx context.Context, msg Message) error
	Close() error
}

// BatchSink is an optional interface implemented by Sinks that can write
// multiple messages in a single call (e.g., SQS SendMessageBatch or Kafka ProduceSync).
// Partial failures should be returned as *BatchError so only failed items are retried or DLQ'd.
type BatchSink interface {
	WriteBatch(ctx context.Context, msgs []Message) error
}

// Transform processes a single Message and returns 0, 1, or many Messages:
//   - 0 messages: filter / drop the message
//   - 1 message:  pass through or mutate
//   - N messages: split / fan-out
type Transform interface {
	Apply(ctx context.Context, msg Message) ([]Message, error)
}
