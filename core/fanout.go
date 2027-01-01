package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
)

// SinkTarget pairs a named Sink with optional header-matching rules.
// When Match is empty, every message matches this target.
type SinkTarget struct {
	Name  string
	Sink  Sink
	Match map[string]string
}

func (t SinkTarget) matches(msg Message) bool {
	if len(t.Match) == 0 {
		return true
	}
	for k, want := range t.Match {
		got, ok := msg.Headers[k]
		if !ok || got != want {
			return false
		}
	}
	return true
}

// FanoutSink writes messages to all SinkTargets whose header rules match.
// When multiple targets match, writes execute concurrently on cloned messages.
type FanoutSink struct {
	targets []SinkTarget
}

var _ Sink = (*FanoutSink)(nil)
var _ BatchSink = (*FanoutSink)(nil)

// NewFanoutSink constructs a FanoutSink wrapping the provided targets.
func NewFanoutSink(targets []SinkTarget) *FanoutSink {
	copied := make([]SinkTarget, len(targets))
	for i, t := range targets {
		copied[i] = SinkTarget{
			Name:  t.Name,
			Sink:  t.Sink,
			Match: maps.Clone(t.Match),
		}
	}
	return &FanoutSink{targets: copied}
}

// Write delivers msg to every matching target concurrently.
// If no target matches, Write returns nil (message is routed/dropped cleanly).
func (f *FanoutSink) Write(ctx context.Context, msg Message) error {
	var matching []SinkTarget
	for _, t := range f.targets {
		if t.matches(msg) {
			matching = append(matching, t)
		}
	}
	if len(matching) == 0 {
		return nil
	}
	if len(matching) == 1 {
		if err := matching[0].Sink.Write(ctx, msg); err != nil {
			return fmt.Errorf("sink %q: %w", matching[0].Name, err)
		}
		return nil
	}

	errs := make([]error, len(matching))
	var wg sync.WaitGroup
	for i, t := range matching {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := t.Sink.Write(ctx, msg.Clone()); err != nil {
				errs[i] = fmt.Errorf("sink %q: %w", t.Name, err)
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// WriteBatch partitions msgs by matching target and dispatches each target's
// slice concurrently via BatchSink.WriteBatch (or Sink.Write fallback).
// Per-message failures are mapped back to original indices in a *BatchError.
func (f *FanoutSink) WriteBatch(ctx context.Context, msgs []Message) error {
	if len(msgs) == 0 {
		return nil
	}

	type targetBatch struct {
		target SinkTarget
		msgs   []Message
		orig   []int
	}

	matchCount := make([]int, len(msgs))
	for _, t := range f.targets {
		for i, m := range msgs {
			if t.matches(m) {
				matchCount[i]++
			}
		}
	}

	batches := make([]targetBatch, 0, len(f.targets))
	for _, t := range f.targets {
		var tb targetBatch
		for i, m := range msgs {
			if !t.matches(m) {
				continue
			}
			out := m
			if matchCount[i] > 1 {
				out = m.Clone()
			}
			tb.msgs = append(tb.msgs, out)
			tb.orig = append(tb.orig, i)
		}
		if len(tb.msgs) > 0 {
			tb.target = t
			batches = append(batches, tb)
		}
	}
	if len(batches) == 0 {
		return nil
	}

	var (
		mu       sync.Mutex
		batchErr = make(map[int]error)
		wg       sync.WaitGroup
	)
	recordErr := func(origIdx int, targetName string, err error) {
		wrapped := fmt.Errorf("sink %q: %w", targetName, err)
		mu.Lock()
		if prev, ok := batchErr[origIdx]; ok {
			batchErr[origIdx] = errors.Join(prev, wrapped)
		} else {
			batchErr[origIdx] = wrapped
		}
		mu.Unlock()
	}

	for _, tb := range batches {
		wg.Add(1)
		go func() {
			defer wg.Done()
			writeTargetBatch(ctx, tb.target, tb.msgs, tb.orig, recordErr)
		}()
	}
	wg.Wait()

	if len(batchErr) == 0 {
		return nil
	}
	return &BatchError{Errors: batchErr}
}

func writeTargetBatch(
	ctx context.Context,
	target SinkTarget,
	msgs []Message,
	orig []int,
	recordErr func(origIdx int, targetName string, err error),
) {
	if bs, ok := target.Sink.(BatchSink); ok {
		err := bs.WriteBatch(ctx, msgs)
		if err == nil {
			return
		}
		var be *BatchError
		if errors.As(err, &be) && len(be.Errors) > 0 {
			for localIdx, entryErr := range be.Errors {
				if localIdx >= 0 && localIdx < len(orig) && entryErr != nil {
					recordErr(orig[localIdx], target.Name, entryErr)
				}
			}
			return
		}
		for _, origIdx := range orig {
			recordErr(origIdx, target.Name, err)
		}
		return
	}

	for localIdx, msg := range msgs {
		if err := target.Sink.Write(ctx, msg); err != nil {
			recordErr(orig[localIdx], target.Name, err)
		}
	}
}

// Close closes every wrapped target sink and joins any errors.
func (f *FanoutSink) Close() error {
	errs := make([]error, len(f.targets))
	for i, t := range f.targets {
		if t.Sink != nil {
			errs[i] = t.Sink.Close()
		}
	}
	return errors.Join(errs...)
}
