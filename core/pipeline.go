package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
)

// Pipeline connects one Source to one Sink through an ordered chain of Transforms.
// The engine owns message lifecycle and ack propagation so connectors stay simple.
type Pipeline struct {
	Name       string
	Source     Source
	Transforms []Transform
	Sink       Sink
	Logger     *slog.Logger
}

// BuildPipeline constructs a Pipeline from config using the provided Registry.
func BuildPipeline(cfg PipelineConfig, reg *Registry, logger *slog.Logger) (*Pipeline, error) {
	if logger == nil {
		logger = slog.Default()
	}

	src, err := reg.NewSource(cfg.Source)
	if err != nil {
		return nil, fmt.Errorf("pipeline %q source: %w", cfg.Name, err)
	}

	transforms := make([]Transform, 0, len(cfg.Transforms))
	for i, tc := range cfg.Transforms {
		t, err := reg.NewTransform(tc)
		if err != nil {
			_ = src.Close()
			return nil, fmt.Errorf("pipeline %q transform[%d]: %w", cfg.Name, i, err)
		}
		transforms = append(transforms, t)
	}

	sink, err := reg.NewSink(cfg.Sink)
	if err != nil {
		_ = src.Close()
		return nil, fmt.Errorf("pipeline %q sink: %w", cfg.Name, err)
	}

	return &Pipeline{
		Name:       cfg.Name,
		Source:     src,
		Transforms: transforms,
		Sink:       sink,
		Logger:     logger.With("pipeline", cfg.Name),
	}, nil
}

// Run reads messages until the Source returns io.EOF or ctx is canceled.
// Both Source and Sink are closed before Run returns.
func (p *Pipeline) Run(ctx context.Context) error {
	logger := p.Logger
	if logger == nil {
		logger = slog.Default()
	}

	defer func() {
		if err := p.Source.Close(); err != nil {
			logger.Error("failed to close source", "err", err)
		}
		if err := p.Sink.Close(); err != nil {
			logger.Error("failed to close sink", "err", err)
		}
	}()

	logger.Info("pipeline started")

	var processed int64
	for {
		msg, err := p.Source.Read(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
				logger.Info("pipeline stopped", "processed", processed)
				return nil
			}
			return fmt.Errorf("pipeline %q read: %w", p.Name, err)
		}

		if err := p.handleMessage(ctx, msg); err != nil {
			// Phase 3 will add retries and DLQ handling right here.
			msg.Complete(err)
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				logger.Info("pipeline stopped", "processed", processed)
				return nil
			}
			logger.Error("message failed", "id", msg.ID, "err", err)
			return err
		}

		msg.Complete(nil)
		processed++
	}
}

func (p *Pipeline) handleMessage(ctx context.Context, msg Message) error {
	current := []Message{msg}

	for _, t := range p.Transforms {
		var next []Message
		for _, m := range current {
			out, err := t.Apply(ctx, m)
			if err != nil {
				return fmt.Errorf("transform: %w", err)
			}
			next = append(next, out...)
		}
		current = next
		// Early exit when all messages were filtered out; caller still acks nil.
		if len(current) == 0 {
			return nil
		}
	}

	for _, out := range current {
		if err := p.Sink.Write(ctx, out); err != nil {
			return fmt.Errorf("write: %w", err)
		}
	}

	return nil
}
