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
	defaultFlushInterval   = 100 * time.Millisecond
)

// Pipeline connects one Source to one Sink (or a FanoutSink) through an ordered
// chain of Transforms, with optional retries, DLQ routing, micro-batching,
// bounded concurrency, and graceful drain.
// The engine owns message lifecycle and ack propagation so connectors stay simple.
type Pipeline struct {
	Name            string
	Source          Source
	Transforms      []Transform
	Sink            Sink
	DLQ             Sink
	Retry           RetryConfig
	Batch           BatchConfig
	Concurrency     int
	BufferSize      int
	ShutdownTimeout time.Duration
	Logger          *slog.Logger
	Metrics         Metrics
	Tracer          Tracer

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

	var sink Sink
	if len(cfg.Sinks) > 0 {
		targets := make([]SinkTarget, 0, len(cfg.Sinks))
		for i, sc := range cfg.Sinks {
			s, err := reg.NewSink(ComponentConfig{Type: sc.Type, Config: sc.Config})
			if err != nil {
				for _, t := range targets {
					_ = t.Sink.Close()
				}
				_ = src.Close()
				return nil, fmt.Errorf("pipeline %q sinks[%d]: %w", cfg.Name, i, err)
			}
			name := sc.Name
			if name == "" {
				name = fmt.Sprintf("%s[%d]", sc.Type, i)
			}
			targets = append(targets, SinkTarget{
				Name:  name,
				Sink:  s,
				Match: sc.When,
			})
		}
		sink = NewFanoutSink(targets)
	} else {
		sink, err = reg.NewSink(cfg.Sink)
		if err != nil {
			_ = src.Close()
			return nil, fmt.Errorf("pipeline %q sink: %w", cfg.Name, err)
		}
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
		Batch:           cfg.Batch,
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
	metrics := p.Metrics
	if metrics == nil {
		metrics = NoopMetrics{}
	}
	tracer := p.Tracer
	if tracer == nil {
		tracer = NoopTracer{}
	}

	concurrency := max(p.Concurrency, 1)
	batchSize := max(p.Batch.Size, 1)
	flushInterval := p.Batch.FlushInterval.Duration()
	if batchSize > 1 && flushInterval <= 0 {
		flushInterval = defaultFlushInterval
	}
	bufferSize := p.BufferSize
	if bufferSize <= 0 {
		bufferSize = concurrency * batchSize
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
		"batch_size", batchSize,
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
			if batchSize <= 1 {
				for msg := range jobs {
					if err := getFatalErr(); err != nil {
						// Pipeline is already aborting from a fatal error; nack queued
						// messages immediately instead of hammering a failing sink/DLQ.
						msg.Complete(err)
						continue
					}
					if err := p.processMessage(workCtx, msg, retry, logger, metrics, tracer, &processed, &dlqed, &failed); err != nil {
						setFatalErr(err)
					}
				}
				return
			}
			p.runBatchWorker(workCtx, jobs, batchSize, flushInterval, retry, logger, metrics, getFatalErr, setFatalErr, &processed, &dlqed, &failed)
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
	metrics Metrics,
	tracer Tracer,
	processed, dlqed, failed *atomic.Int64,
) error {
	start := time.Now()
	spanCtx, endSpan := tracer.Start(ctx, p.Name, &msg)
	defer func() {
		metrics.ObserveDuration(p.Name, time.Since(start))
	}()

	attempts, err := p.handleWithRetry(spanCtx, msg, retry, logger, metrics)
	if err == nil {
		endSpan(nil)
		msg.Complete(nil)
		processed.Add(1)
		metrics.IncProcessed(p.Name)
		return nil
	}

	// If drain timed out mid-retry or mid-write, nack so the source redelivers.
	finalErr := p.failOrigin(spanCtx, msg, attempts, err, logger, metrics, dlqed, failed)
	endSpan(finalErr)
	return finalErr
}

func (p *Pipeline) failOrigin(
	ctx context.Context,
	msg Message,
	attempts int,
	err error,
	logger *slog.Logger,
	metrics Metrics,
	dlqed, failed *atomic.Int64,
) error {
	if ctx.Err() != nil {
		failed.Add(1)
		metrics.IncFailed(p.Name)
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
			metrics.IncFailed(p.Name)
			msg.Complete(combined)
			logger.Error("message failed and dlq write failed", "id", msg.ID, "attempts", attempts, "err", combined)
			return combined
		}

		dlqed.Add(1)
		metrics.IncDLQ(p.Name)
		logger.Warn("message sent to dlq", "id", msg.ID, "attempts", attempts, "err", err)
		msg.Complete(nil)
		return nil
	}

	failed.Add(1)
	metrics.IncFailed(p.Name)
	msg.Complete(err)
	logger.Error("message failed", "id", msg.ID, "attempts", attempts, "err", err)
	return err
}

func (p *Pipeline) runBatchWorker(
	ctx context.Context,
	jobs <-chan Message,
	batchSize int,
	flushInterval time.Duration,
	retry resolvedRetry,
	logger *slog.Logger,
	metrics Metrics,
	getFatalErr func() error,
	setFatalErr func(error),
	processed, dlqed, failed *atomic.Int64,
) {
	batch := make([]Message, 0, batchSize)
	timer := time.NewTimer(flushInterval)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	stopAndDrainTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}

	drainJobs := func(err error) {
		for msg := range jobs {
			msg.Complete(err)
		}
	}

	for {
		msg, ok := <-jobs
		if !ok {
			return
		}
		if err := getFatalErr(); err != nil {
			msg.Complete(err)
			drainJobs(err)
			return
		}

		batch = append(batch[:0], msg)
		timer.Reset(flushInterval)

	collect:
		for len(batch) < batchSize {
			select {
			case next, ok := <-jobs:
				if !ok {
					stopAndDrainTimer()
					break collect
				}
				if err := getFatalErr(); err != nil {
					stopAndDrainTimer()
					next.Complete(err)
					for _, m := range batch {
						m.Complete(err)
					}
					drainJobs(err)
					return
				}
				batch = append(batch, next)
			case <-timer.C:
				break collect
			case <-ctx.Done():
				stopAndDrainTimer()
				for _, m := range batch {
					failed.Add(1)
					m.Complete(ctx.Err())
				}
				setFatalErr(ctx.Err())
				drainJobs(ctx.Err())
				return
			}
		}
		stopAndDrainTimer()

		if err := p.processBatch(ctx, batch, retry, logger, metrics, processed, dlqed, failed); err != nil {
			setFatalErr(err)
			drainJobs(err)
			return
		}
	}
}

type pendingBatchItem struct {
	originIdx int
	msg       Message
	attempts  int
	lastErr   error
}

func (p *Pipeline) processBatch(
	ctx context.Context,
	batch []Message,
	retry resolvedRetry,
	logger *slog.Logger,
	metrics Metrics,
	processed, dlqed, failed *atomic.Int64,
) error {
	start := time.Now()
	metrics.ObserveBatchSize(p.Name, len(batch))
	defer func() {
		metrics.ObserveDuration(p.Name, time.Since(start))
	}()

	pending := make([]pendingBatchItem, 0, len(batch))
	remaining := make([]int, len(batch))
	finalized := make([]bool, len(batch))
	var firstFatal error

	nackUnfinalized := func(err error) {
		for i, m := range batch {
			if !finalized[i] {
				finalized[i] = true
				failed.Add(1)
				metrics.IncFailed(p.Name)
				m.Complete(err)
			}
		}
	}

	for i, origin := range batch {
		out, attempts, err := p.applyTransformsWithRetry(ctx, origin, retry, logger, metrics)
		if err != nil {
			finalized[i] = true
			if fatal := p.failOrigin(ctx, origin, attempts, err, logger, metrics, dlqed, failed); fatal != nil {
				firstFatal = fatal
				nackUnfinalized(fatal)
				return firstFatal
			}
			continue
		}
		if len(out) == 0 {
			finalized[i] = true
			origin.Complete(nil)
			processed.Add(1)
			metrics.IncProcessed(p.Name)
			continue
		}
		remaining[i] = len(out)
		for _, m := range out {
			pending = append(pending, pendingBatchItem{originIdx: i, msg: m})
		}
	}

	if len(pending) == 0 {
		return nil
	}

	for attempt := 1; attempt <= retry.maxAttempts; attempt++ {
		toSend := make([]Message, len(pending))
		for i, item := range pending {
			toSend[i] = item.msg.Clone()
		}

		err := writeBatchWithFallback(ctx, p.Sink, toSend)
		if err == nil {
			for _, item := range pending {
				remaining[item.originIdx]--
				if remaining[item.originIdx] == 0 && !finalized[item.originIdx] {
					finalized[item.originIdx] = true
					batch[item.originIdx].Complete(nil)
					processed.Add(1)
					metrics.IncProcessed(p.Name)
				}
			}
			return nil
		}

		var be *BatchError
		isBatchErr := errors.As(err, &be) && len(be.Errors) > 0
		var nextPending []pendingBatchItem
		for i, item := range pending {
			var entryErr error
			if isBatchErr {
				entryErr = be.Errors[i]
			} else {
				entryErr = err
			}
			if entryErr == nil {
				remaining[item.originIdx]--
				if remaining[item.originIdx] == 0 && !finalized[item.originIdx] {
					finalized[item.originIdx] = true
					batch[item.originIdx].Complete(nil)
					processed.Add(1)
					metrics.IncProcessed(p.Name)
				}
				continue
			}
			item.attempts = attempt
			item.lastErr = fmt.Errorf("write: %w", entryErr)
			nextPending = append(nextPending, item)
		}
		pending = nextPending

		if len(pending) == 0 {
			return nil
		}
		if ctx.Err() != nil || attempt == retry.maxAttempts {
			break
		}

		metrics.IncRetried(p.Name)
		delay := backoffDelay(attempt, retry.initialDelay, retry.maxDelay, retry.randFloat64)
		logger.Warn("batch write failed, retrying failed items",
			"failed_count", len(pending),
			"attempt", attempt,
			"max_attempts", retry.maxAttempts,
			"delay", delay,
			"err", err,
		)
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				for i := range pending {
					pending[i].lastErr = ctx.Err()
				}
				goto finalize
			}
		}
	}

finalize:
	for _, item := range pending {
		if finalized[item.originIdx] {
			continue
		}
		finalized[item.originIdx] = true
		if fatal := p.failOrigin(ctx, batch[item.originIdx], item.attempts, item.lastErr, logger, metrics, dlqed, failed); fatal != nil {
			if firstFatal == nil {
				firstFatal = fatal
			}
		}
	}
	return firstFatal
}

func (p *Pipeline) applyTransformsWithRetry(ctx context.Context, msg Message, retry resolvedRetry, logger *slog.Logger, metrics Metrics) ([]Message, int, error) {
	if len(p.Transforms) == 0 {
		return []Message{msg.Clone()}, 1, nil
	}
	var lastErr error
	for attempt := 1; attempt <= retry.maxAttempts; attempt++ {
		out, err := p.applyTransforms(ctx, msg.Clone())
		if err == nil {
			return out, attempt, nil
		}
		lastErr = err
		if ctx.Err() != nil || attempt == retry.maxAttempts {
			return nil, attempt, lastErr
		}
		metrics.IncRetried(p.Name)
		delay := backoffDelay(attempt, retry.initialDelay, retry.maxDelay, retry.randFloat64)
		logger.Warn("transform attempt failed, retrying",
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
				return nil, attempt, ctx.Err()
			}
		}
	}
	return nil, retry.maxAttempts, lastErr
}

func writeBatchWithFallback(ctx context.Context, sink Sink, msgs []Message) error {
	if bs, ok := sink.(BatchSink); ok {
		return bs.WriteBatch(ctx, msgs)
	}
	batchErrs := make(map[int]error)
	for i, msg := range msgs {
		if err := sink.Write(ctx, msg); err != nil {
			batchErrs[i] = err
		}
	}
	if len(batchErrs) == 0 {
		return nil
	}
	return &BatchError{Errors: batchErrs}
}

func (p *Pipeline) handleWithRetry(ctx context.Context, msg Message, retry resolvedRetry, logger *slog.Logger, metrics Metrics) (int, error) {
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

		metrics.IncRetried(p.Name)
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
	current, err := p.applyTransforms(ctx, msg)
	if err != nil {
		return err
	}
	if len(current) == 0 {
		return nil
	}

	for _, out := range current {
		if err := p.Sink.Write(ctx, out); err != nil {
			return fmt.Errorf("write: %w", err)
		}
	}

	return nil
}

func (p *Pipeline) applyTransforms(ctx context.Context, msg Message) ([]Message, error) {
	current := []Message{msg}

	for _, t := range p.Transforms {
		var next []Message
		for _, m := range current {
			out, err := t.Apply(ctx, m)
			if err != nil {
				return nil, fmt.Errorf("transform: %w", err)
			}
			next = append(next, out...)
		}
		current = next
		// Early exit when all messages were filtered out; caller still acks nil.
		if len(current) == 0 {
			return nil, nil
		}
	}

	return current, nil
}
