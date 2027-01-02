package core

import (
	"context"
	"errors"
	"sync"
)

// RunAll runs multiple pipelines concurrently and shares graceful cancellation.
// If any pipeline exits with a fatal error, sibling pipelines are canceled so
// they drain cleanly, and all errors are returned via errors.Join.
func RunAll(ctx context.Context, pipelines []*Pipeline) error {
	if len(pipelines) == 0 {
		return nil
	}
	if len(pipelines) == 1 {
		return pipelines[0].Run(ctx)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	errs := make([]error, len(pipelines))
	var wg sync.WaitGroup
	for i, p := range pipelines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p.Run(runCtx); err != nil {
				errs[i] = err
				cancel()
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}
