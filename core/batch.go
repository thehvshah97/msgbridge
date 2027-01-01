package core

import (
	"fmt"
	"slices"
	"strings"
)

// BatchError reports per-message failures from a BatchSink.WriteBatch call.
// Keys in Errors are 0-based indices into the msgs slice passed to WriteBatch.
type BatchError struct {
	Errors map[int]error
}

// Error returns a concise summary of the failed batch entries.
func (e *BatchError) Error() string {
	if e == nil || len(e.Errors) == 0 {
		return "batch write failed"
	}
	idxs := make([]int, 0, len(e.Errors))
	for i := range e.Errors {
		idxs = append(idxs, i)
	}
	slices.Sort(idxs)
	parts := make([]string, 0, len(idxs))
	for _, i := range idxs {
		parts = append(parts, fmt.Sprintf("[%d]: %v", i, e.Errors[i]))
	}
	return fmt.Sprintf("batch write failed for %d message(s): %s", len(idxs), strings.Join(parts, "; "))
}

// Unwrap exposes all underlying entry errors to errors.Is and errors.As.
func (e *BatchError) Unwrap() []error {
	if e == nil || len(e.Errors) == 0 {
		return nil
	}
	idxs := make([]int, 0, len(e.Errors))
	for i := range e.Errors {
		idxs = append(idxs, i)
	}
	slices.Sort(idxs)
	errs := make([]error, 0, len(idxs))
	for _, i := range idxs {
		if e.Errors[i] != nil {
			errs = append(errs, e.Errors[i])
		}
	}
	return errs
}
