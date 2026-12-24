// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/topology"
)

type configuredChainRun func(
	context.Context,
	*config.Config,
	*slog.Logger,
	...dingo.ConfigOptionFunc,
) error

type configuredChainFactory struct {
	configs                   map[string]*config.Config
	logger                    *slog.Logger
	options                   []dingo.ConfigOptionFunc
	processObservabilityOwner string
	run                       configuredChainRun
	loadTopology              func(*config.Config) (*topology.TopologyConfig, error)
	processTracing            *dingo.ProcessTracing
}

func (f *configuredChainFactory) New(
	ctx context.Context,
	name string,
) (chainRuntime, error) {
	ownsProcessObservability := name == f.processObservabilityOwner
	if !ownsProcessObservability && f.processTracing != nil {
		if err := f.processTracing.WaitReady(ctx); err != nil {
			return nil, fmt.Errorf("wait for process tracing owner: %w", err)
		}
	}
	cfg, ok := f.configs[name]
	if !ok || cfg == nil {
		return nil, fmt.Errorf("configuration for chain %q is missing", name)
	}
	topo, err := f.loadTopology(cfg)
	if err != nil {
		return nil, fmt.Errorf("load topology: %w", err)
	}
	// Prometheus and pprof describe the process, not one node. The owner keeps
	// the configured listeners; peers retain every chain-scoped listener,
	// including health, while registering their labelled metrics in the shared
	// process registry.
	runtimeCfg := *cfg
	if !ownsProcessObservability {
		runtimeCfg.MetricsPort = 0
		runtimeCfg.DebugPort = 0
	}
	options := slices.Clone(f.options)
	options = append(
		options,
		dingo.WithChainInstanceName(name),
		dingo.WithMetricExportEnabled(ownsProcessObservability),
		dingo.WithMetricExportNetworkAttributes(len(f.configs) == 1),
		dingo.WithProcessTracing(f.processTracing, ownsProcessObservability),
		dingo.WithTracingResourceNetworkAttributes(len(f.configs) == 1),
		dingo.WithTopologyConfig(topo),
	)
	return &configuredChainRuntime{
		run: func(ctx context.Context) error {
			err := f.run(
				ctx,
				&runtimeCfg,
				f.logger.With("chain", name),
				options...,
			)
			if ownsProcessObservability && f.processTracing != nil {
				f.processTracing.FailReady(err)
			}
			return err
		},
	}, nil
}

type configuredChainRuntime struct {
	run func(context.Context) error

	mu      sync.Mutex
	started bool
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	err     error
}

func (r *configuredChainRuntime) Start(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started {
		return errors.New("chain runtime already started")
	}
	if r.run == nil {
		return errors.New("chain runtime has no run function")
	}
	runCtx, cancel := context.WithCancel(ctx)
	r.started = true
	r.ctx = runCtx
	r.cancel = cancel
	r.done = make(chan struct{})
	go func() {
		err := r.run(runCtx)
		r.mu.Lock()
		r.err = err
		close(r.done)
		r.mu.Unlock()
	}()
	return nil
}

func (r *configuredChainRuntime) Wait() error {
	r.mu.Lock()
	if !r.started {
		r.mu.Unlock()
		return errors.New("chain runtime not started")
	}
	done := r.done
	r.mu.Unlock()
	<-done
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *configuredChainRuntime) Stop() error {
	r.mu.Lock()
	if !r.started {
		r.mu.Unlock()
		return nil
	}
	cancel := r.cancel
	runCtx := r.ctx
	done := r.done
	r.mu.Unlock()
	cancel()
	<-done
	r.mu.Lock()
	defer r.mu.Unlock()
	// A runtime that reports only its cancelled context observed the host's
	// ordinary stop request. Every other error, including a shutdown error
	// returned after cancellation, remains actionable.
	if runCtx.Err() != nil && isOnlyContextError(r.err) &&
		errors.Is(r.err, runCtx.Err()) {
		return nil
	}
	return r.err
}

// RunChains runs the effective named chain configurations as one process
// lifecycle. Each instance keeps its own node, plugin host, EventBus, storage,
// and SDK role adapters; the first instance owns the shared process metrics
// and pprof listeners and OTLP metrics export.
func RunChains(
	ctx context.Context,
	chains []config.NamedChainConfig,
	logger *slog.Logger,
	opts ...dingo.ConfigOptionFunc,
) error {
	if len(chains) == 0 {
		return errors.New("at least one chain configuration is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	names := make([]string, 0, len(chains))
	configs := make(map[string]*config.Config, len(chains))
	for _, chain := range chains {
		names = append(names, chain.Name)
		configs[chain.Name] = chain.Config
	}
	factory := &configuredChainFactory{
		configs:                   configs,
		logger:                    logger,
		options:                   slices.Clone(opts),
		processObservabilityOwner: names[0],
		run:                       Run,
		loadTopology:              config.LoadTopologyConfigFor,
		processTracing:            dingo.NewProcessTracing(),
	}
	host, err := newChainHost(names, factory)
	if err != nil {
		return err
	}
	hostErr := host.Run(ctx)
	shutdownTimeout, _ := time.ParseDuration(config.DefaultShutdownTimeout)
	if chains[0].Config != nil {
		if configured, parseErr := time.ParseDuration(
			chains[0].Config.ShutdownTimeout,
		); parseErr == nil && configured > 0 {
			shutdownTimeout = configured
		}
	}
	shutdownCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		shutdownTimeout,
	)
	tracingErr := factory.processTracing.Shutdown(shutdownCtx)
	cancel()
	return errors.Join(
		finishChainHostRun(ctx, hostErr, dingo.ReExec),
		tracingErr,
	)
}

func finishChainHostRun(
	ctx context.Context,
	err error,
	reExec func() error,
) error {
	if errors.Is(err, errChainRestartRequested) {
		if reExecErr := reExec(); reExecErr != nil {
			return errors.Join(err, reExecErr)
		}
		return nil
	}
	return normalizeChainHostError(ctx, err)
}

func normalizeChainHostError(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) && isOnlyContextError(err) {
		return nil
	}
	return err
}
