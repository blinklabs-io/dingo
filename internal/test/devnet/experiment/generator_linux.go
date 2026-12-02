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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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
	Process             ProcessSpec            `json:"process"`
	Target              string                 `json:"target"`
	Endpoint            string                 `json:"endpoint"`
	DeclaredOffers      uint64                 `json:"declared_offers"`
	MinimumPulls        uint64                 `json:"minimum_pulls"`
	ExpectedUnavailable uint64                 `json:"expected_unavailable"`
	ValueWorkload       *ValueWorkloadEvidence `json:"value_workload,omitempty"`
}

// ValueWorkloadEvidence binds the resolved value workload to the exact
// generator script that expresses it. Funding and refill wallets describe the
// script's realized flow; they do not claim a separate ledger query surface.
type ValueWorkloadEvidence struct {
	TransactionsPerSecond float64 `json:"transactions_per_second"`
	TransactionCount      uint64  `json:"transaction_count"`
	InputsPerTx           uint64  `json:"inputs_per_tx"`
	OutputsPerTx          uint64  `json:"outputs_per_tx"`
	FeeLovelace           uint64  `json:"fee_lovelace"`
	AddTxSize             uint64  `json:"add_tx_size"`
	TTL                   uint64  `json:"ttl"`
	InitCooldownSeconds   float64 `json:"init_cooldown_seconds"`
	InitialFundingOutputs uint64  `json:"initial_funding_outputs"`
	FundingInput          string  `json:"funding_input"`
	FundingLovelace       string  `json:"funding_lovelace"`
	FundingWallet         string  `json:"funding_wallet"`
	RefillWallet          string  `json:"refill_wallet"`
	GeneratorScriptSHA256 string  `json:"generator_script_sha256"`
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
	if p.ValueWorkload != nil {
		if err = VerifyValueWorkloadScript(raw, *p.ValueWorkload); err != nil {
			return nil, err
		}
		if p.Process.InputFiles[input] !=
			p.ValueWorkload.GeneratorScriptSHA256 {
			return nil, errors.New(
				"value workload script digest differs from its process input",
			)
		}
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

// VerifyValueWorkloadScript checks that the generated script expresses every
// effective value-workload field retained in experiment evidence.
func VerifyValueWorkloadScript(
	raw []byte,
	w ValueWorkloadEvidence,
) error {
	if w.TransactionCount == 0 ||
		math.IsNaN(w.TransactionsPerSecond) ||
		math.IsInf(w.TransactionsPerSecond, 0) ||
		w.TransactionsPerSecond <= 0 ||
		w.InputsPerTx == 0 || w.InputsPerTx > math.MaxInt ||
		w.OutputsPerTx == 0 || w.OutputsPerTx > math.MaxInt ||
		w.AddTxSize > math.MaxInt ||
		math.IsNaN(w.InitCooldownSeconds) ||
		math.IsInf(w.InitCooldownSeconds, 0) ||
		w.InitCooldownSeconds < 0 ||
		w.InitialFundingOutputs == 0 ||
		w.FundingInput == "" || w.FundingLovelace == "" ||
		w.FundingWallet == "" || w.RefillWallet == "" ||
		len(w.GeneratorScriptSHA256) != 64 {
		return errors.New("incomplete value workload evidence")
	}
	requiredFunding := w.InputsPerTx
	if w.OutputsPerTx < w.InputsPerTx && w.TransactionCount > 1 {
		deficit := w.InputsPerTx - w.OutputsPerTx
		additionalTransactions := w.TransactionCount - 1
		if additionalTransactions > (^uint64(0)-requiredFunding)/deficit {
			return errors.New("value workload funding population overflows")
		}
		requiredFunding += additionalTransactions * deficit
	}
	if w.InitialFundingOutputs != requiredFunding {
		return errors.New("value workload funding population mismatch")
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if digest != w.GeneratorScriptSHA256 {
		return errors.New("value workload generator script digest mismatch")
	}
	var commands []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &commands); err != nil {
		return err
	}
	initIndex, addIndex, submitIndex := -1, -1, -1
	fundingSubmitIndex := -1
	delayIndex := -1
	delays := 0
	for index, command := range commands {
		if len(command) != 1 {
			return errors.New("generator command must contain exactly one action")
		}
		if value, ok := command["InitWallet"]; ok {
			var wallet string
			if initIndex >= 0 || json.Unmarshal(value, &wallet) != nil ||
				wallet != w.FundingWallet {
				return errors.New("value workload funding wallet mismatch")
			}
			initIndex = index
		}
		if value, ok := command["AddFund"]; ok {
			if addIndex >= 0 {
				return errors.New("value workload has multiple funding actions")
			}
			var arguments []json.RawMessage
			if json.Unmarshal(value, &arguments) != nil || len(arguments) != 5 {
				return errors.New("invalid value workload AddFund action")
			}
			var era, wallet, input, key string
			var lovelace json.Number
			if json.Unmarshal(arguments[0], &era) != nil ||
				json.Unmarshal(arguments[1], &wallet) != nil ||
				json.Unmarshal(arguments[2], &input) != nil ||
				json.Unmarshal(arguments[3], &lovelace) != nil ||
				json.Unmarshal(arguments[4], &key) != nil ||
				era != "Conway" || wallet != w.FundingWallet ||
				input != w.FundingInput || lovelace.String() != w.FundingLovelace ||
				key != "faucet" {
				return errors.New("value workload funding action mismatch")
			}
			addIndex = index
		}
		if value, ok := command["Delay"]; ok {
			var delay float64
			if json.Unmarshal(value, &delay) != nil ||
				math.IsNaN(delay) || math.IsInf(delay, 0) || delay < 0 {
				return errors.New("invalid value workload startup delay")
			}
			if delay != w.InitCooldownSeconds {
				return errors.New("value workload startup delay mismatch")
			}
			delays++
			delayIndex = index
		}
		if value, ok := command["Submit"]; ok {
			var arguments []json.RawMessage
			if json.Unmarshal(value, &arguments) != nil || len(arguments) != 4 {
				return errors.New("invalid value workload Submit action")
			}
			var mode map[string]json.RawMessage
			if string(arguments[1]) == `"LocalSocket"` {
				if fundingSubmitIndex >= 0 ||
					verifyValueWorkloadFundingSubmit(arguments, w) != nil {
					return errors.New("value workload funding split mismatch")
				}
				fundingSubmitIndex = index
				continue
			}
			if json.Unmarshal(arguments[1], &mode) != nil || mode["Benchmark"] == nil {
				continue
			}
			if submitIndex >= 0 {
				return errors.New("value workload has multiple Benchmark submissions")
			}
			if err := verifyValueWorkloadSubmit(arguments, w); err != nil {
				return err
			}
			submitIndex = index
		}
	}
	if initIndex < 0 || addIndex <= initIndex || submitIndex <= addIndex {
		return errors.New("value workload funding and submission order mismatch")
	}
	if w.InitialFundingOutputs == 1 {
		if fundingSubmitIndex >= 0 {
			return errors.New("value workload contains an undeclared funding split")
		}
	} else if fundingSubmitIndex <= addIndex || fundingSubmitIndex >= submitIndex {
		return errors.New("value workload funding split order mismatch")
	}
	if w.InitCooldownSeconds == 0 {
		if delays != 0 {
			return errors.New("value workload contains an undeclared startup delay")
		}
	} else if delays != 1 || delayIndex <= addIndex || delayIndex >= submitIndex {
		return errors.New("value workload startup delay is not between funding and submission")
	}
	return nil
}

func verifyValueWorkloadFundingSubmit(
	arguments []json.RawMessage,
	w ValueWorkloadEvidence,
) error {
	var parameters struct {
		Fee       *uint64 `json:"txParamFee"`
		AddTxSize *uint64 `json:"txParamAddTxSize"`
		TTL       *uint64 `json:"txParamTTL"`
	}
	if err := json.Unmarshal(arguments[2], &parameters); err != nil ||
		parameters.Fee == nil || parameters.AddTxSize == nil ||
		parameters.TTL == nil || *parameters.Fee != w.FeeLovelace ||
		*parameters.AddTxSize != w.AddTxSize || *parameters.TTL != w.TTL {
		return errors.New("value workload funding transaction parameters mismatch")
	}
	var split map[string]json.RawMessage
	if err := json.Unmarshal(arguments[3], &split); err != nil {
		return err
	}
	var splitArguments []json.RawMessage
	if err := json.Unmarshal(split["SplitN"], &splitArguments); err != nil ||
		len(splitArguments) != 3 {
		return errors.New("invalid value workload funding SplitN generator")
	}
	var wallet string
	var pay map[string][]string
	var outputs uint64
	if json.Unmarshal(splitArguments[0], &wallet) != nil ||
		json.Unmarshal(splitArguments[1], &pay) != nil ||
		json.Unmarshal(splitArguments[2], &outputs) != nil ||
		wallet != w.FundingWallet || len(pay["PayToAddr"]) != 2 ||
		pay["PayToAddr"][0] != "faucet" ||
		pay["PayToAddr"][1] != w.FundingWallet ||
		outputs != w.InitialFundingOutputs {
		return errors.New("value workload funding SplitN flow mismatch")
	}
	return nil
}

func verifyValueWorkloadSubmit(
	arguments []json.RawMessage,
	w ValueWorkloadEvidence,
) error {
	var mode map[string]json.RawMessage
	if err := json.Unmarshal(arguments[1], &mode); err != nil {
		return err
	}
	var benchmark []json.RawMessage
	if err := json.Unmarshal(mode["Benchmark"], &benchmark); err != nil ||
		len(benchmark) != 3 {
		return errors.New("invalid value workload Benchmark action")
	}
	var rate float64
	var count uint64
	if json.Unmarshal(benchmark[1], &rate) != nil ||
		json.Unmarshal(benchmark[2], &count) != nil ||
		rate != w.TransactionsPerSecond || count != w.TransactionCount {
		return errors.New("value workload rate or transaction count mismatch")
	}
	var parameters struct {
		Fee       *uint64 `json:"txParamFee"`
		AddTxSize *uint64 `json:"txParamAddTxSize"`
		TTL       *uint64 `json:"txParamTTL"`
	}
	if err := json.Unmarshal(arguments[2], &parameters); err != nil ||
		parameters.Fee == nil || parameters.AddTxSize == nil ||
		parameters.TTL == nil || *parameters.Fee != w.FeeLovelace ||
		*parameters.AddTxSize != w.AddTxSize || *parameters.TTL != w.TTL {
		return errors.New("value workload transaction parameters mismatch")
	}
	var take map[string]json.RawMessage
	if err := json.Unmarshal(arguments[3], &take); err != nil {
		return err
	}
	var takeArguments []json.RawMessage
	if err := json.Unmarshal(take["Take"], &takeArguments); err != nil ||
		len(takeArguments) != 2 {
		return errors.New("invalid value workload Take generator")
	}
	var takeCount uint64
	if json.Unmarshal(takeArguments[0], &takeCount) != nil ||
		takeCount != w.TransactionCount {
		return errors.New("value workload Take count mismatch")
	}
	var cycle map[string]json.RawMessage
	if err := json.Unmarshal(takeArguments[1], &cycle); err != nil {
		return err
	}
	var ntoM map[string]json.RawMessage
	if err := json.Unmarshal(cycle["Cycle"], &ntoM); err != nil {
		return err
	}
	var ntoMArguments []json.RawMessage
	if err := json.Unmarshal(ntoM["NtoM"], &ntoMArguments); err != nil ||
		len(ntoMArguments) != 6 {
		return errors.New("invalid value workload NtoM generator")
	}
	var source string
	var pay map[string][]string
	var inputs, outputs uint64
	if json.Unmarshal(ntoMArguments[0], &source) != nil ||
		json.Unmarshal(ntoMArguments[1], &pay) != nil ||
		json.Unmarshal(ntoMArguments[2], &inputs) != nil ||
		json.Unmarshal(ntoMArguments[3], &outputs) != nil ||
		source != w.FundingWallet ||
		len(pay["PayToAddr"]) != 2 || pay["PayToAddr"][0] != "faucet" ||
		pay["PayToAddr"][1] != w.RefillWallet ||
		inputs != w.InputsPerTx || outputs != w.OutputsPerTx ||
		string(ntoMArguments[5]) != "null" {
		return errors.New("value workload NtoM flow mismatch")
	}
	if w.AddTxSize == 0 {
		if string(ntoMArguments[4]) != "null" {
			return errors.New("value workload unexpectedly enables metadata padding")
		}
		return nil
	}
	var padding uint64
	if json.Unmarshal(ntoMArguments[4], &padding) != nil ||
		padding != w.AddTxSize {
		return errors.New("value workload metadata padding mismatch")
	}
	return nil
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
