//go:build linux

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

package experiment

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// GeneratorPlan selects an existing finite reference tx-generator script. Its
// config and every referenced artifact are supplied as checksummed inputs.
// DeclaredOffers is distinct announced IDs, not the configured nominal TPS.
type GeneratorPlan struct {
	Process             ProcessSpec `json:"process"`
	Target              string      `json:"target"`
	Endpoint            string      `json:"endpoint"`
	DeclaredOffers      uint64      `json:"declared_offers"`
	MinimumPulls        uint64      `json:"minimum_pulls"`
	ExpectedUnavailable uint64      `json:"expected_unavailable"`
}

// ReferenceGenerator uses ordinary reference binaries with their existing
// detailed stdout traces. It does not introduce a deployment/build dependency.
type ReferenceGenerator struct {
	Process *Process
	plan    GeneratorPlan
	capture GeneratorCapture
}

// StartGenerator starts the real NtN generator after network readiness. A
// successful exit without the declared offers, pulls and summary cannot pass.
func StartGenerator(
	ctx context.Context,
	p GeneratorPlan,
	directory string,
	j *Journal,
	observe func(GeneratorEvent) error,
) (*ReferenceGenerator, error) {
	if len(p.Process.Arguments) < 2 ||
		(p.Process.Arguments[0] != "json" && p.Process.Arguments[0] != "json_highlevel") ||
		p.Target == "" ||
		p.DeclaredOffers == 0 ||
		p.MinimumPulls == 0 {
		return nil, errors.New(
			"reference generator requires a finite checked script and declared positive NtN populations",
		)
	}
	input := p.Process.Arguments[1]
	if !filepath.IsAbs(input) || p.Process.InputFiles[input] == "" {
		return nil, errors.New(
			"reference generator script is not a declared checksummed input",
		)
	}
	raw, err := os.ReadFile(input)
	if err != nil {
		return nil, err
	}
	if err = verifyGeneratorScriptTarget(raw, p.Endpoint); err != nil {
		return nil, err
	}
	for _, arg := range p.Process.Arguments {
		if arg == "--cardano-tracer" || arg == "-t" ||
			strings.HasPrefix(arg, "--cardano-tracer=") {
			return nil, errors.New(
				"generator capture requires its detailed stdout source, without a forwarding dependency",
			)
		}
	}
	g := &ReferenceGenerator{plan: p}
	proc, err := StartCommand(
		ctx,
		p.Process,
		directory,
		j,
		func(record JSONRecord) error {
			e, err := g.capture.Observe(record.Raw)
			if err != nil {
				return err
			}
			if e == nil {
				return nil
			}
			e.Artifact = record.Artifact
			e.Frame = record.Frame
			if err = j.Append(p.Process.Name+".generator."+e.Thread, p.Process.Generation, e.Kind, e.At, map[string]any{"artifact": record.Artifact, "frame": record.Frame, "prepared_items": len(e.Prepared)}); err != nil {
				return err
			}
			if observe != nil {
				return observe(*e)
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	g.Process = proc
	return g, nil
}

func verifyGeneratorScriptTarget(raw []byte, endpoint string) error {
	if _, _, err := net.SplitHostPort(endpoint); err != nil {
		return err
	}
	var commands []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &commands); err != nil {
		return err
	}
	benchmarks := 0
	for _, command := range commands {
		submit, ok := command["Submit"]
		if !ok {
			continue
		}
		var arguments []json.RawMessage
		if err := json.Unmarshal(submit, &arguments); err != nil ||
			len(arguments) != 4 {
			return errors.New("invalid generator Submit action")
		}
		var destination map[string]json.RawMessage
		if err := json.Unmarshal(arguments[1], &destination); err != nil {
			return err
		}
		benchmark, ok := destination["Benchmark"]
		if !ok {
			continue
		}
		var parameters []json.RawMessage
		if err := json.Unmarshal(benchmark, &parameters); err != nil ||
			len(parameters) != 3 {
			return errors.New("invalid generator Benchmark destination")
		}
		var targets []struct {
			Address string `json:"addr"`
			Port    uint16 `json:"port"`
		}
		if err := json.Unmarshal(parameters[0], &targets); err != nil ||
			len(targets) == 0 {
			return errors.New("generator Benchmark lacks target endpoints")
		}
		for _, target := range targets {
			if target.Port == 0 ||
				net.JoinHostPort(
					target.Address,
					strconv.FormatUint(uint64(target.Port), 10),
				) != endpoint {
				return errors.New(
					"generator script destination differs from its declared target",
				)
			}
		}
		benchmarks++
	}
	if benchmarks == 0 {
		return errors.New(
			"generator script has no verified Benchmark submission",
		)
	}
	return nil
}

// Finish checks the source barrier after all submission workers, complete pipe
// capture and a clean process exit. Reference stdout rendering/write failures
// are reported on stderr even when the generator continues; they invalidate
// this recording independently of the final submission statistics.
func (g *ReferenceGenerator) Finish(
	ctx context.Context,
	windowEnd time.Time,
) error {
	if err := g.Process.Wait(ctx); err != nil {
		return err
	}
	if !g.Process.CompletedBefore(windowEnd) {
		return errors.New(
			"reference generator did not finish execution and capture inside its fixed offer window",
		)
	}
	path := filepath.Join(
		g.Process.directory,
		fmt.Sprintf(
			"%s.%d.stderr.raw.gz",
			g.plan.Process.Name,
			g.plan.Process.Generation,
		),
	)
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close() //nolint:errcheck
	z, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer z.Close() //nolint:errcheck
	r := bufio.NewReader(z)
	for {
		line, readErr := r.ReadString('\n')
		if strings.Contains(line, "Error rendering trace message:") ||
			strings.Contains(line, "Error writing trace message to stdout:") {
			return errors.New(
				"reference generator stdout source reports lost or corrupt trace records",
			)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	return g.capture.Verify(
		g.plan.DeclaredOffers,
		g.plan.MinimumPulls,
		g.plan.ExpectedUnavailable,
	)
}
