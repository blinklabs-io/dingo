// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
)

var (
	errChainHostStopped = errors.New("chain host stopped")
	errChainHostRunning = errors.New("chain host already running")
)

type chainRuntime interface {
	Start(context.Context) error
	Wait() error
	Stop() error
}

type chainRuntimeFactory interface {
	New(context.Context, string) (chainRuntime, error)
}

type namedChainRuntime struct {
	name    string
	runtime chainRuntime
}

// chainHost owns runtime lifecycle in configuration order. Its mutex covers
// Start so Stop cannot overtake a runtime while that runtime is entering its
// running state.
type chainHost struct {
	factory      chainRuntimeFactory
	orderedNames []string

	mu        sync.Mutex
	running   bool
	stopping  bool
	cancel    context.CancelFunc
	started   []namedChainRuntime
	runtimes  map[string]chainRuntime
	stopOnce  sync.Once
	stopError error
}

func newChainHost(
	names []string,
	factory chainRuntimeFactory,
) (*chainHost, error) {
	if factory == nil {
		return nil, errors.New("chain runtime factory is required")
	}
	seen := make(map[string]struct{}, len(names))
	orderedNames := make([]string, len(names))
	for i, name := range names {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("chain name at index %d is empty", i)
		}
		if _, ok := seen[name]; ok {
			return nil, fmt.Errorf("duplicate chain name %q", name)
		}
		seen[name] = struct{}{}
		orderedNames[i] = name
	}
	return &chainHost{
		factory:      factory,
		orderedNames: orderedNames,
		runtimes:     make(map[string]chainRuntime, len(names)),
	}, nil
}

type chainRuntimeResult struct {
	name string
	err  error
}

func (h *chainHost) Run(ctx context.Context) error {
	runCtx, err := h.beginRun(ctx)
	if err != nil {
		return err
	}
	results := make(chan chainRuntimeResult, len(h.orderedNames))
	for _, name := range h.orderedNames {
		if err := runCtx.Err(); err != nil {
			return h.stopAfterContext(err)
		}
		runtime, err := h.factory.New(runCtx, name)
		if err != nil {
			return errors.Join(
				fmt.Errorf("create chain %q runtime: %w", name, err),
				h.Stop(),
			)
		}
		if runtime == nil {
			return errors.Join(
				fmt.Errorf("create chain %q runtime: nil runtime", name),
				h.Stop(),
			)
		}
		if err := h.start(name, runtime, runCtx); err != nil {
			return errors.Join(err, h.Stop())
		}
		go func() {
			results <- chainRuntimeResult{name: name, err: runtime.Wait()}
		}()

		// Do not start another instance after a runtime has already failed.
		select {
		case result := <-results:
			return h.finishRuntime(runCtx, result)
		default:
		}
	}

	select {
	case result := <-results:
		return h.finishRuntime(runCtx, result)
	case <-runCtx.Done():
		return h.stopAfterContext(runCtx.Err())
	}
}

func (h *chainHost) stopAfterContext(ctxErr error) error {
	if stopErr := h.Stop(); stopErr != nil {
		return stopErr
	}
	return ctxErr
}

func (h *chainHost) beginRun(ctx context.Context) (context.Context, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopping {
		return nil, errChainHostStopped
	}
	if h.running {
		return nil, errChainHostRunning
	}
	runCtx, cancel := context.WithCancel(ctx)
	h.running = true
	h.cancel = cancel
	return runCtx, nil
}

func (h *chainHost) start(
	name string,
	runtime chainRuntime,
	ctx context.Context,
) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopping {
		if err := runtime.Stop(); err != nil {
			return errors.Join(errChainHostStopped, err)
		}
		return errChainHostStopped
	}
	h.started = append(h.started, namedChainRuntime{
		name:    name,
		runtime: runtime,
	})
	h.runtimes[name] = runtime
	if err := runtime.Start(ctx); err != nil {
		return fmt.Errorf("start chain %q runtime: %w", name, err)
	}
	return nil
}

func (h *chainHost) finishRuntime(
	ctx context.Context,
	result chainRuntimeResult,
) error {
	if ctx.Err() != nil && (result.err == nil ||
		(isOnlyContextError(result.err) && errors.Is(result.err, ctx.Err()))) {
		return h.stopAfterContext(ctx.Err())
	}
	if result.err == nil {
		return h.Stop()
	}
	return errors.Join(
		fmt.Errorf("chain %q runtime: %w", result.name, result.err),
		h.Stop(),
	)
}

func isOnlyContextError(err error) bool {
	if err == nil || (!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded)) {
		return false
	}
	return !hasNonContextError(err)
}

func hasNonContextError(err error) bool {
	if err == nil {
		return false
	}
	type multiUnwrapper interface {
		Unwrap() []error
	}
	if joined, ok := err.(multiUnwrapper); ok {
		return slices.ContainsFunc(joined.Unwrap(), hasNonContextError)
	}
	type unwrapper interface {
		Unwrap() error
	}
	if wrapped, ok := err.(unwrapper); ok {
		return hasNonContextError(wrapped.Unwrap())
	}
	return !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded)
}

func (h *chainHost) Stop() error {
	h.stopOnce.Do(func() {
		h.mu.Lock()
		h.stopping = true
		if h.cancel != nil {
			h.cancel()
		}
		started := append([]namedChainRuntime(nil), h.started...)
		h.mu.Unlock()

		for _, item := range slices.Backward(started) {
			if err := item.runtime.Stop(); err != nil {
				h.stopError = errors.Join(
					h.stopError,
					fmt.Errorf(
						"stop chain %q runtime: %w",
						item.name,
						err,
					),
				)
			}
		}
	})
	return h.stopError
}
