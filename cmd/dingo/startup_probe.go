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

package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/settingsresolve"
)

// startupProbes holds the health listeners bound for a serving start before
// settings resolution, keyed by chain name. Resolving the settings of a
// v0.94.2 data directory opens its metadata store and runs the schema
// migration, which can take long enough for an orchestrator's startup probe
// to kill the process; the listeners answer liveness meanwhile. serveRun
// takes each one over for that chain's preflight.
type startupProbes struct {
	byChain map[string]*boundHealthProbe
}

type startupProbesKey struct{}

func withStartupProbes(ctx context.Context, p *startupProbes) context.Context {
	if p == nil {
		return ctx
	}
	return context.WithValue(ctx, startupProbesKey{}, p)
}

func startupProbesFrom(ctx context.Context) *startupProbes {
	p, _ := ctx.Value(startupProbesKey{}).(*startupProbes)
	return p
}

// take returns the probe bound for chain. found is false when no listener was
// bound ahead of the preflight, which then binds its own; a nil probe with
// found true is a bind that failed or an operator's opt-out.
func (p *startupProbes) take(
	chain string,
) (probe *boundHealthProbe, found bool) {
	if p == nil {
		return nil, false
	}
	probe, found = p.byChain[chain]
	delete(p.byChain, chain)
	return probe, found
}

// shutdown releases every listener not yet taken over.
func (p *startupProbes) shutdown(ctx context.Context) {
	if p == nil {
		return
	}
	shutdownCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx), 5*time.Second,
	)
	defer cancel()
	for chain, probe := range p.byChain {
		delete(p.byChain, chain)
		if probe == nil {
			continue
		}
		if err := serveHealthProbe(
			slog.Default(), "startup", probe,
		).Shutdown(shutdownCtx); err != nil {
			slog.Warn(
				"stopping startup health probe",
				"chain", chain, "error", err,
			)
		}
	}
}

// resolveStartupSettings applies the persisted node settings to every chain
// configuration. A start that will run the node serves the health probe for
// the duration, since resolution may migrate the metadata store; the probe is
// returned for serveRun to hand to the preflight.
func resolveStartupSettings(
	cfg *config.Config,
	mode config.RunMode,
	logger *slog.Logger,
) (*startupProbes, error) {
	var probes *startupProbes
	if mode.RequiresListeners() {
		probes = &startupProbes{byChain: map[string]*boundHealthProbe{}}
		_ = cfg.UpdateChainConfigs(func(
			name string, chainCfg *config.Config,
		) error {
			probe := bindServeHealthProbe(
				chainCfg, logger.With("chain", name),
			)
			serveHealthProbe(logger.With("chain", name), "startup", probe)
			probes.byChain[name] = probe
			return nil
		})
	}
	err := cfg.UpdateChainConfigs(func(
		_ string, chainCfg *config.Config,
	) error {
		return settingsresolve.Apply(chainCfg)
	})
	if err != nil {
		probes.shutdown(context.Background())
		return nil, err
	}
	return probes, nil
}
