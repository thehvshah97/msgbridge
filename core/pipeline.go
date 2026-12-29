package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultInitialDelay    = 100 * time.Millisecond
	defaultMaxDelay        = 5 * time.Second
	defaultShutdownTimeout = 30 * time.Second
)

// Pipeline connects one Source to one Sink through an ordered chain of Transforms,
// with optional retries, DLQ routing, bounded concurrency, and graceful drain.
// The engine owns message lifecycle and ack propagation so connectors stay simple.
type Pipeline struct {
	Name            string
	Source          Source
	Transforms      []Transform
	Sink            Sink
	DLQ             Sink
	Retry           RetryConfig
	Concurrency     int
	BufferSize      int
	ShutdownTimeout time.Duration
	Logger          *slog.Logger

	// randFloat64 allows deterministic jitter in tests; defaults to math/rand/v2.Float64.
	randFloat64 func() float64
}

// BuildPipeline constructs a Pipeline from config using the provided Registry.
func BuildPipeline(cfg PipelineConfig, reg *Registry, logger *slog.Logger) (*Pipeline, error) {
	if logger == nil {
		logger = slog.Default()
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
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

	var dlq Sink
	if cfg.DLQ != nil {
		dlq, err = reg.NewSink(*cfg.DLQ)
		if err != nil {
			_ = sink.Close()
			_ = src.Close()
			return nil, fmt.Errorf("pipeline %q dlq: %w", cfg.Name, err)
		}
	}

	return &Pipeline{
		Name:            cfg.Name,
		Source:          src,
		Transforms:      transforms,
		Sink:            sink,
		DLQ:             dlq,
		Retry:           cfg.Retry,
		Concurrency:     cfg.Concurrency,
		BufferSize:      cfg.BufferSize,
		ShutdownTimeout: cfg.ShutdownTimeout.Duration(),
		Logger:          logger.With("pipeline", cfg.Name),
	}, nil
}

type resolvedRetry struct {
	maxAttempts  int
	initialDelay time.Duration
	maxDelay     time.Duration
	randFloat64  func() float64
}

func (p *Pipeline) resolveRetry() resolvedRetry {
	r := resolvedRetry{
		maxAttempts:  max(p.Retry.MaxAttempts, 1),
		initialDelay: p.Retry.InitialDelay.Duration(),
		maxDelay:     p.Retry.MaxDelay.Duration(),
		randFloat64:  p.randFloat64,
	}
	if r.randFloat64 == nil {
		r.randFloat64 = rand.Float64
	}
	if r.maxAttempts > 1 {
		if r.initialDelay <= 0 {
			r.initialDelay = defaultInitialDelay
		}
		if r.maxDelay <= 0 {
			r.maxDelay = defaultMaxDelay
		}
		if r.maxDelay < r.initialDelay {
			r.maxDelay = r.initialDelay
		}
	}
	return r
}

// backoffDelay computes exponential backoff with equal jitter: [delay/2, delay).
func backoffDelay(attempt int, initial, maxDelay time.Duration, randFn func() float64) time.Duration {
	if initial <= 0 {
		return 0
	}
	if maxDelay <= 0 || maxDelay < initial {
		maxDelay = initial
	}
	delay := initial
	for i := 1; i < attempt; i++ {
		if delay >= maxDelay || delay > maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}
	half := delay / 2
	return half + time.Duration(float64(delay-half)*randFn())
}

// Run reads messages until the Source returns io.EOF, ctx is canceled, or a fatal
// processing error occurs. On cancellation, Run stops reading and drains in-flight
// workers up to ShutdownTimeout. Source, Sink, and DLQ are closed before Run returns.
func (p *Pipeline) Run(ctx context.Context) error {
	logger := p.Logger
	if logger == nil {
		logger = slog.Default()
	}

	concurrency := max(p.Concurrency, 1)
	bufferSize := p.BufferSize
	if bufferSize <= 0 {
		bufferSize = concurrency
	}
	shutdownTimeout := p.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownTimeout
	}
	retry := p.resolveRetry()

	defer func() {
		if err := p.Source.Close(); err != nil {
			logger.Error("failed to close source", "err", err)
		}
		if err := p.Sink.Close(); err != nil {
			logger.Error("failed to close sink", "err", err)
		}
		if p.DLQ != nil {
			if err := p.DLQ.Close(); err != nil {
				logger.Error("failed to close dlq", "err", err)
			}
		}
	}()

	logger.Info("pipeline started",
		"concurrency", concurrency,
		"buffer_size", bufferSize,
		"max_attempts", retry.maxAttempts,
		"dlq_enabled", p.DLQ != nil,
		"shutdown_timeout", shutdownTimeout,
	)

	// readCtx stops the source reader on external shutdown or fatal worker error.
	readCtx, cancelRead := context.WithCancel(ctx)
	defer cancelRead()

	// workCtx stays alive while draining in-flight messages after ctx is canceled,
	// and only cancels if ShutdownTimeout expires before workers finish.
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()

	var (
		errMu    sync.Mutex
		errOnce  sync.Once
		fatalErr error

		processed atomic.Int64
		dlqed     atomic.Int64
		failed    atomic.Int64
	)

	setFatalErr := func(err error) {
		if err == nil {
			return
		}
		errOnce.Do(func() {
			errMu.Lock()
			fatalErr = err
			errMu.Unlock()
			cancelRead()
		})
	}
	getFatalErr := func() error {
		errMu.Lock()
		defer errMu.Unlock()
		return fatalErr
	}

	jobs := make(chan Message, bufferSize)
	doneCh := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			timer := time.NewTimer(shutdownTimeout)
			defer timer.Stop()
			select {
			case <-timer.C:
				logger.Warn("shutdown drain timeout exceeded, canceling in-flight work", "timeout", shutdownTimeout)
				cancelWork()
			case <-doneCh:
			}
		case <-doneCh:
		}
	}()

	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for msg := range jobs {
				if err := getFatalErr(); err != nil {
					// Pipeline is already aborting from a fatal error; nack queued
					// messages immediately instead of hammering a failing sink/DLQ.
					msg.Complete(err)
					continue
				}
				if err := p.processMessage(workCtx, msg, retry, logger, &processed, &dlqed, &failed); err != nil {
					setFatalErr(err)
				}
			}
		}()
	}

readLoop:
	for {
		msg, err := p.Source.Read(readCtx)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) || readCtx.Err() != nil {
				break
			}
			setFatalErr(fmt.Errorf("pipeline %q read: %w", p.Name, err))
			break
		}

		if readCtx.Err() != nil {
			// Cancellation already fired while Read returned; nack so the source redelivers.
			msg.Complete(readCtx.Err())
			break
		}

		select {
		case jobs <- msg:
		case <-readCtx.Done():
			// Never handed to a worker; nack so the source redelivers it.
			msg.Complete(readCtx.Err())
			break readLoop
		}
	}

	close(jobs)
	wg.Wait()
	close(doneCh)

	err := getFatalErr()
	logger.Info("pipeline stopped",
		"processed", processed.Load(),
		"dlq", dlqed.Load(),
		"failed", failed.Load(),
		"err", err,
	)
	return err
}

func (p *Pipeline) processMessage(
	ctx context.Context,
	msg Message,
	retry resolvedRetry,
	logger *slog.Logger,
	processed, dlqed, failed *atomic.Int64,
) error {
	attempts, err := p.handleWithRetry(ctx, msg, retry, logger)
	if err == nil {
		msg.Complete(nil)
		processed.Add(1)
		return nil
	}

	// If drain timed out mid-retry or mid-write, nack so the source redelivers.
	if ctx.Err() != nil {
		failed.Add(1)
		msg.Complete(ctx.Err())
		logger.Warn("message interrupted by shutdown timeout", "id", msg.ID, "attempts", attempts, "err", err)
		return fmt.Errorf("shutdown drain interrupted message %q: %w", msg.ID, ctx.Err())
	}

	if p.DLQ != nil {
		dlqMsg := msg.Clone()
		if dlqMsg.Headers == nil {
			dlqMsg.Headers = make(map[string]string)
		}
		dlqMsg.Headers["dlq.error"] = err.Error()
		dlqMsg.Headers["dlq.attempts"] = strconv.Itoa(attempts)
		dlqMsg.Headers["dlq.pipeline"] = p.Name
		dlqMsg.Headers["dlq.timestamp"] = time.Now().UTC().Format(time.RFC3339Nano)

		if dlqErr := p.DLQ.Write(ctx, dlqMsg); dlqErr != nil {
			combined := fmt.Errorf("dlq write failed (original error: %w): %w", err, dlqErr)
			failed.Add(1)
			msg.Complete(combined)
			logger.Error("message failed and dlq write failed", "id", msg.ID, "attempts", attempts, "err", combined)
			return combined
		}

		dlqed.Add(1)
		logger.Warn("message sent to dlq", "id", msg.ID, "attempts", attempts, "err", err)
		msg.Complete(nil)
		return nil
	}

	failed.Add(1)
	msg.Complete(err)
	logger.Error("message failed", "id", msg.ID, "attempts", attempts, "err", err)
	return err
}

func (p *Pipeline) handleWithRetry(ctx context.Context, msg Message, retry resolvedRetry, logger *slog.Logger) (int, error) {
	var lastErr error
	for attempt := 1; attempt <= retry.maxAttempts; attempt++ {
		// Clone per attempt so a mutating transform never corrupts retries or DLQ payloads.
		lastErr = p.handleMessage(ctx, msg.Clone())
		if lastErr == nil {
			return attempt, nil
		}
		if ctx.Err() != nil {
			return attempt, lastErr
		}
		if attempt == retry.maxAttempts {
			return attempt, lastErr
		}

		delay := backoffDelay(attempt, retry.initialDelay, retry.maxDelay, retry.randFloat64)
		logger.Warn("message attempt failed, retrying",
			"id", msg.ID,
			"attempt", attempt,
			"max_attempts", retry.maxAttempts,
			"delay", delay,
			"err", lastErr,
		)

		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return attempt, ctx.Err()
			}
		}
	}
	return retry.maxAttempts, lastErr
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
