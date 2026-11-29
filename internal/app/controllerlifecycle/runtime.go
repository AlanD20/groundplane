// Package controllerlifecycle supervises the Controller's runtime loops.
package controllerlifecycle

import (
	"context"
	"fmt"
	"sync"
)

type Worker interface {
	Run(context.Context)
}

type Runtime struct {
	Operation string
	Stopped   string
	Run       func(context.Context) error
}

// Run cancels all loops on the first runtime exit and joins every loop before
// the caller closes shared resources. Failures retain runtime declaration order.
func Run(ctx context.Context, background []Worker, runtimes []Runtime) []error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var workers sync.WaitGroup
	for _, worker := range background {
		if worker == nil {
			continue
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			worker.Run(runCtx)
		}()
	}

	done := make(chan struct{}, len(runtimes))
	failures := make([]error, len(runtimes))
	started := 0
	for index, runtime := range runtimes {
		if runtime.Run == nil {
			continue
		}
		started++
		go func() {
			err := runtime.Run(runCtx)
			if err == nil && runCtx.Err() == nil {
				err = fmt.Errorf("%s stopped unexpectedly", runtime.Stopped)
			}
			failures[index] = Wrap(runtime.Operation, err)
			done <- struct{}{}
		}()
	}
	<-done
	cancel()
	for range started - 1 {
		<-done
	}
	workers.Wait()
	return failures
}

func Wrap(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("controller: %s: %w", operation, err)
}
