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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/topology"
	"github.com/stretchr/testify/require"
)

func TestConfiguredChainRuntimeWaitReturnsRunError(t *testing.T) {
	t.Parallel()
	wantErr := errors.New("run failed")
	runtime := &configuredChainRuntime{
		run: func(context.Context) error { return wantErr },
	}
	require.NoError(t, runtime.Start(t.Context()))
	require.ErrorIs(t, runtime.Wait(), wantErr)
	require.ErrorIs(t, runtime.Stop(), wantErr)
}

func TestConfiguredChainRuntimeStopIgnoresContextCancellation(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	runtime := &configuredChainRuntime{
		run: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return fmt.Errorf("run stopped: %w", ctx.Err())
		},
	}
	require.NoError(t, runtime.Start(t.Context()))
	<-started
	require.NoError(t, runtime.Stop())
}

func TestConfiguredChainRuntimeStopPreservesPeerShutdownError(
	t *testing.T,
) {
	t.Parallel()
	started := make(chan struct{})
	wantErr := errors.New("peer shutdown failed")
	runtime := &configuredChainRuntime{
		run: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return errors.Join(ctx.Err(), wantErr)
		},
	}
	require.NoError(t, runtime.Start(t.Context()))
	<-started
	require.ErrorIs(t, runtime.Stop(), wantErr)
}

func TestConfiguredChainRuntimeStopPreservesInternalDeadline(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	runtime := &configuredChainRuntime{
		run: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return context.DeadlineExceeded
		},
	}
	require.NoError(t, runtime.Start(t.Context()))
	<-started
	require.ErrorIs(t, runtime.Stop(), context.DeadlineExceeded)
}

func TestConfiguredChainRuntimeStopCancelsRun(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	runtime := &configuredChainRuntime{
		run: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return nil
		},
	}
	require.NoError(t, runtime.Start(t.Context()))
	<-started
	require.NoError(t, runtime.Stop())
	require.NoError(t, runtime.Wait())
}

func TestNormalizeChainHostError(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, normalizeChainHostError(ctx, context.Canceled))
	require.NoError(t, normalizeChainHostError(
		ctx,
		fmt.Errorf("wait for process tracing owner: %w", context.Canceled),
	))

	wantErr := errors.New("shutdown failed")
	err := normalizeChainHostError(
		ctx,
		errors.Join(
			fmt.Errorf(
				"wait for process tracing owner: %w",
				context.Canceled,
			),
			wantErr,
		),
	)
	require.ErrorIs(t, err, wantErr)
}

func TestFinishChainHostRunReExecutesRestart(t *testing.T) {
	reExecErr := errors.New("re-exec failed")
	called := false
	err := finishChainHostRun(
		t.Context(),
		errors.Join(errChainRestartRequested, errors.New("shutdown failed")),
		func() error {
			called = true
			return reExecErr
		},
	)
	require.True(t, called)
	require.ErrorIs(t, err, errChainRestartRequested)
	require.ErrorIs(t, err, reExecErr)
}

func TestFinishChainHostRunReturnsAfterSuccessfulReExec(t *testing.T) {
	called := false
	err := finishChainHostRun(
		t.Context(),
		errChainRestartRequested,
		func() error {
			called = true
			return nil
		},
	)
	require.True(t, called)
	require.NoError(t, err)
}

func TestConfiguredChainFactorySelectsNamedConfig(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{Network: "preview"}
	wantErr := errors.New("finished")
	var gotCfg *config.Config
	factory := &configuredChainFactory{
		configs: map[string]*config.Config{"preview-a": cfg},
		logger:  slog.Default(),
		run: func(
			_ context.Context,
			got *config.Config,
			_ *slog.Logger,
			_ ...dingo.ConfigOptionFunc,
		) error {
			gotCfg = got
			return wantErr
		},
		loadTopology: func(got *config.Config) (*topology.TopologyConfig, error) {
			require.Same(t, cfg, got)
			return &topology.TopologyConfig{}, nil
		},
		processObservabilityOwner: "preview-a",
	}
	runtime, err := factory.New(t.Context(), "preview-a")
	require.NoError(t, err)
	require.NoError(t, runtime.Start(t.Context()))
	require.ErrorIs(t, runtime.Wait(), wantErr)
	require.Equal(t, cfg, gotCfg)
	require.NotSame(t, cfg, gotCfg)
}

func TestConfiguredChainFactoryWaitsForTracingOwner(t *testing.T) {
	t.Parallel()
	wantErr := errors.New("owner setup failed")
	process := dingo.NewProcessTracing()
	factory := &configuredChainFactory{
		configs: map[string]*config.Config{
			"peer": {Network: "preview"},
		},
		logger:                    slog.Default(),
		processObservabilityOwner: "owner",
		processTracing:            process,
		loadTopology: func(*config.Config) (*topology.TopologyConfig, error) {
			return &topology.TopologyConfig{}, nil
		},
	}
	done := make(chan error, 1)
	go func() {
		_, err := factory.New(t.Context(), "peer")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("peer returned before tracing owner was ready: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	process.FailReady(wantErr)
	require.ErrorIs(t, <-done, wantErr)
}

func TestConfiguredChainFactorySelectsOneProcessObservabilityOwner(
	t *testing.T,
) {
	t.Parallel()
	type observedConfig struct {
		metrics uint
		debug   uint
		health  uint
	}
	observed := make(chan observedConfig, 2)
	owner := &config.Config{
		Network: "preview", MetricsPort: 12798, DebugPort: 6060,
		HealthPort: 12799,
	}
	peer := &config.Config{
		Network: "mainnet", MetricsPort: 12808, DebugPort: 6061,
		HealthPort: 12809,
	}
	factory := &configuredChainFactory{
		configs: map[string]*config.Config{
			"owner": owner,
			"peer":  peer,
		},
		logger:                    slog.Default(),
		processObservabilityOwner: "owner",
		run: func(
			_ context.Context,
			got *config.Config,
			_ *slog.Logger,
			_ ...dingo.ConfigOptionFunc,
		) error {
			observed <- observedConfig{
				metrics: got.MetricsPort,
				debug:   got.DebugPort,
				health:  got.HealthPort,
			}
			return nil
		},
		loadTopology: func(*config.Config) (*topology.TopologyConfig, error) {
			return &topology.TopologyConfig{}, nil
		},
	}

	ownerRuntime, err := factory.New(t.Context(), "owner")
	require.NoError(t, err)
	require.NoError(t, ownerRuntime.Start(t.Context()))
	require.NoError(t, ownerRuntime.Wait())
	peerRuntime, err := factory.New(t.Context(), "peer")
	require.NoError(t, err)
	require.NoError(t, peerRuntime.Start(t.Context()))
	require.NoError(t, peerRuntime.Wait())

	require.Equal(t, observedConfig{
		metrics: 12798, debug: 6060, health: 12799,
	}, <-observed)
	require.Equal(t, observedConfig{health: 12809}, <-observed)
	// Factory ownership must not rewrite the effective configurations retained
	// by the process host.
	require.EqualValues(t, 12808, peer.MetricsPort)
	require.EqualValues(t, 6061, peer.DebugPort)
}
