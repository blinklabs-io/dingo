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
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ValueWorkloadSetupCompleteMessage is the verifier-pinned boundary emitted
// after the final local-socket split cooldown and before Benchmark starts.
const ValueWorkloadSetupCompleteMessage = "IO value workload setup complete"

// PlutusWorkloadSetupCompleteMessage is emitted by the pinned high-level
// compiler after each split submission and its cooldown. The final expected
// occurrence is the Plutus benchmark's setup boundary.
const PlutusWorkloadSetupCompleteMessage = "Splitting step: Done"

// GeneratorPlan selects an existing finite reference tx-generator script. Its
// config and every referenced artifact are supplied as checksummed inputs.
// DeclaredOffers is distinct announced IDs, not the configured nominal TPS.
type GeneratorPlan struct {
	Process             ProcessSpec             `json:"process"`
	Target              string                  `json:"target"`
	Endpoint            string                  `json:"endpoint"`
	Destinations        []GeneratorDestination  `json:"destinations"`
	DeclaredOffers      uint64                  `json:"declared_offers"`
	MinimumPulls        uint64                  `json:"minimum_pulls"`
	ExpectedUnavailable uint64                  `json:"expected_unavailable"`
	ValueWorkload       *ValueWorkloadEvidence  `json:"value_workload,omitempty"`
	PlutusWorkload      *PlutusWorkloadEvidence `json:"plutus_workload,omitempty"`
	TracerSocket        string                  `json:"tracer_socket,omitempty"`
}

// GeneratorDestination binds one measured-node identity and optional pinned
// profile identity to an exact NtN endpoint in the Benchmark action.
type GeneratorDestination struct {
	Target      string `json:"target"`
	Endpoint    string `json:"endpoint"`
	ProfileName string `json:"profile_name,omitempty"`
}

// PlutusWorkloadEvidence binds the selected pinned IO profile and exact
// high-level generator inputs to the calibrated budget emitted by that process.
type PlutusWorkloadEvidence struct {
	SourceRevision        string                  `json:"source_revision"`
	ProfileName           string                  `json:"profile_name"`
	SourceGeneratorPath   string                  `json:"source_generator_path"`
	SourceGeneratorSHA256 string                  `json:"source_generator_sha256"`
	GeneratorScriptSHA256 string                  `json:"generator_script_sha256"`
	Workload              IOProfilePlutus         `json:"workload"`
	MinimumUTxOLovelace   uint64                  `json:"minimum_utxo_lovelace"`
	AddTxSize             uint64                  `json:"add_tx_size"`
	InitCooldownSeconds   float64                 `json:"init_cooldown_seconds"`
	LocalNodeSocketPath   string                  `json:"local_node_socket_path"`
	NodeConfigFile        string                  `json:"node_config_file"`
	SigningKey            string                  `json:"signing_key"`
	RedeemerPath          string                  `json:"redeemer_path"`
	ShelleyGenesisPath    string                  `json:"shelley_genesis_path"`
	ShelleyGenesisSHA256  string                  `json:"shelley_genesis_sha256"`
	AlonzoGenesisPath     string                  `json:"alonzo_genesis_path"`
	AlonzoGenesisSHA256   string                  `json:"alonzo_genesis_sha256"`
	SetupSteps            uint64                  `json:"setup_steps"`
	Budget                PlutusBudgetExpectation `json:"budget"`
}

func (p PlutusWorkloadEvidence) validate() error {
	if p.SourceRevision != IOProfileSourceRevision || p.ProfileName == "" ||
		!filepath.IsAbs(p.SourceGeneratorPath) ||
		len(p.SourceGeneratorSHA256) != 64 ||
		len(p.GeneratorScriptSHA256) != 64 || p.Workload.Type == "" ||
		!slices.Contains([]string{
			"LimitSaturationLoop",
			"LimitTxPerBlock_8",
			"LimitTxPerBlock_4",
		}, p.Workload.Type) ||
		p.Workload.Script == "" || len(p.Workload.Redeemer) == 0 ||
		p.Workload.TransactionCount == 0 || p.Workload.InputsPerTx != 1 ||
		p.Workload.OutputsPerTx == 0 || p.Workload.FeeLovelace == 0 ||
		p.MinimumUTxOLovelace == 0 || p.AddTxSize > math.MaxInt ||
		math.IsNaN(p.InitCooldownSeconds) ||
		math.IsInf(p.InitCooldownSeconds, 0) ||
		p.InitCooldownSeconds < 0 || !filepath.IsAbs(p.LocalNodeSocketPath) ||
		!filepath.IsAbs(p.NodeConfigFile) || !filepath.IsAbs(p.SigningKey) ||
		!filepath.IsAbs(p.RedeemerPath) ||
		!filepath.IsAbs(p.ShelleyGenesisPath) ||
		len(p.ShelleyGenesisSHA256) != 64 ||
		!filepath.IsAbs(p.AlonzoGenesisPath) ||
		len(p.AlonzoGenesisSHA256) != 64 || p.SetupSteps == 0 {
		return errors.New(
			"plutus workload lacks a complete pinned high-level generator contract",
		)
	}
	if rate, ok := new(big.Rat).SetString(
		p.Workload.TransactionsPerSecond,
	); !ok || rate.Sign() <= 0 {
		return errors.New("plutus workload has an invalid canonical rate")
	}
	return p.Budget.validate()
}

// ValueWorkloadEvidence binds the resolved value workload to the exact
// generator script that expresses it. Funding, benchmark and destination
// wallets describe the script's realized flow; they do not claim a separate
// ledger query surface.
type ValueWorkloadEvidence struct {
	TransactionsPerSecond  float64 `json:"transactions_per_second"`
	TransactionCount       uint64  `json:"transaction_count"`
	InputsPerTx            uint64  `json:"inputs_per_tx"`
	OutputsPerTx           uint64  `json:"outputs_per_tx"`
	FeeLovelace            uint64  `json:"fee_lovelace"`
	MinimumUTxOLovelace    uint64  `json:"minimum_utxo_lovelace"`
	AddTxSize              uint64  `json:"add_tx_size"`
	TTL                    uint64  `json:"ttl"`
	InitCooldownSeconds    float64 `json:"init_cooldown_seconds"`
	RequiredFundingOutputs uint64  `json:"required_funding_outputs"`
	InitialFundingOutputs  uint64  `json:"initial_funding_outputs"`
	FundingInput           string  `json:"funding_input"`
	FundingLovelace        string  `json:"funding_lovelace"`
	FundingWallet          string  `json:"funding_wallet"`
	BenchmarkWallet        string  `json:"benchmark_wallet"`
	DestinationWallet      string  `json:"destination_wallet"`
	GeneratorScriptSHA256  string  `json:"generator_script_sha256"`
}

// ValueWorkloadSplitStep describes one level of the reference compiler's
// bounded pre-splitting phase. The first step has one transaction and an exact
// output value; later steps split each selected input into 30 outputs.
type ValueWorkloadSplitStep struct {
	Transactions   uint64
	OutputsPerTx   uint64
	OutputLovelace uint64
}

// ValueWorkloadMinimumInput reproduces the reference compiler's value-workload
// funding requirement for each benchmark input. Each transaction must fund all
// outputs and its fee; integer division rounds down before the compiler adds
// one lovelace.
func ValueWorkloadMinimumInput(
	inputs, outputs, minimumOutput, fee uint64,
) (uint64, error) {
	if inputs == 0 || outputs == 0 || minimumOutput == 0 {
		return 0, errors.New(
			"value workload requires positive input, output and minimum UTxO values",
		)
	}
	if outputs > (^uint64(0)-fee)/minimumOutput {
		return 0, errors.New("value workload minimum input overflows")
	}
	total := minimumOutput*outputs + fee
	minimumInput := total/inputs + 1
	if minimumInput == 0 {
		return 0, errors.New("value workload minimum input overflows")
	}
	return minimumInput, nil
}

// CompileValueWorkloadSplits reproduces the reference compiler's recursive
// 30-output splitting plan for an independent input population. minimumInput
// is the result of ValueWorkloadMinimumInput for an ordinary value workload.
func CompileValueWorkloadSplits(
	required, minimumInput, fee uint64,
) ([]ValueWorkloadSplitStep, uint64, error) {
	if required == 0 || minimumInput == 0 {
		return nil, 0, errors.New(
			"value workload requires positive funding and minimum input values",
		)
	}
	value := minimumInput
	remaining := required
	fullSplits := make([]uint64, 0)
	for remaining >= 30 {
		transactions := remaining / 30
		if remaining%30 != 0 {
			transactions++
		}
		fullSplits = append(fullSplits, transactions)
		if value > (^uint64(0)-fee)/30 {
			return nil, 0, errors.New(
				"value workload split value overflows",
			)
		}
		value = value*30 + fee
		remaining = transactions
	}
	steps := []ValueWorkloadSplitStep{{
		Transactions:   1,
		OutputsPerTx:   remaining,
		OutputLovelace: value,
	}}
	for _, transactions := range slices.Backward(fullSplits) {
		steps = append(steps, ValueWorkloadSplitStep{
			Transactions: transactions,
			OutputsPerTx: 30,
		})
	}
	actual := required
	if required >= 30 {
		if fullSplits[0] > ^uint64(0)/30 {
			return nil, 0, errors.New(
				"value workload funding population overflows",
			)
		}
		actual = fullSplits[0] * 30
	}
	return steps, actual, nil
}

// ReferenceGenerator uses ordinary reference binaries with their existing
// detailed stdout traces. It does not introduce a deployment/build dependency.
type ReferenceGenerator struct {
	Process  *Process
	plan     GeneratorPlan
	sessions uint64
	capture  GeneratorCapture
	setup    chan GeneratorEvent
	done     chan struct{}

	interruptMu sync.Mutex
	interrupt   *generatorInterruption
}

type generatorInterruption struct {
	observedAt time.Time
	stopped    chan error
}

type verifiedGeneratorPlan struct {
	sessions         uint64
	setupMessage     string
	setupOccurrences uint64
}

// GeneratorReplay retains the setup occurrence and verified transaction
// population reconstructed from a raw generator JSON stream.
type GeneratorReplay struct {
	Setup      GeneratorEvent      `json:"setup"`
	Completion GeneratorCompletion `json:"completion"`
}

func generatorScriptInput(p GeneratorPlan) (string, error) {
	if len(p.Process.Arguments) < 2 ||
		(p.Process.Arguments[0] != "json" &&
			p.Process.Arguments[0] != "json_highlevel") ||
		p.Target == "" || p.DeclaredOffers == 0 || p.MinimumPulls == 0 {
		return "", errors.New(
			"reference generator requires a finite checked script and declared positive NtN populations",
		)
	}
	input := p.Process.Arguments[1]
	if !filepath.IsAbs(input) || p.Process.InputFiles[input] == "" {
		return "", errors.New(
			"reference generator script is not a declared checksummed input",
		)
	}
	return input, nil
}

func verifyGeneratorPlan(
	p GeneratorPlan,
	raw []byte,
) (verifiedGeneratorPlan, error) {
	var result verifiedGeneratorPlan
	input, err := generatorScriptInput(p)
	if err != nil {
		return result, err
	}
	want := p.Process.InputFiles[input]
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != want {
		return result, errors.New(
			"reference generator script digest differs from its process input",
		)
	}
	primaryDestination := false
	for _, destination := range p.Destinations {
		if destination.Target == p.Target && destination.Endpoint == p.Endpoint {
			primaryDestination = true
			break
		}
	}
	if !primaryDestination {
		return result, errors.New(
			"reference generator target is not one of its exact destinations",
		)
	}
	if p.ValueWorkload != nil && p.PlutusWorkload != nil {
		return result, errors.New(
			"reference generator cannot declare multiple managed workload contracts",
		)
	}
	if p.ValueWorkload == nil && p.PlutusWorkload == nil {
		if p.Process.Arguments[0] != "json" {
			return result, errors.New(
				"unmanaged workload requires the low-level generator interface",
			)
		}
		result.sessions, err = verifyGeneratorScriptTargets(raw, p.Destinations)
		result.setupMessage = ValueWorkloadSetupCompleteMessage
		result.setupOccurrences = 1
	}
	if p.ValueWorkload != nil {
		if p.Process.Arguments[0] != "json" {
			return result, errors.New(
				"value workload requires the low-level generator interface",
			)
		}
		result.sessions, err = verifyGeneratorScriptTargets(raw, p.Destinations)
		if err == nil {
			err = VerifyValueWorkloadScript(raw, *p.ValueWorkload)
		}
		if err == nil && want != p.ValueWorkload.GeneratorScriptSHA256 {
			err = errors.New(
				"value workload script digest differs from its process input",
			)
		}
		result.setupMessage = ValueWorkloadSetupCompleteMessage
		result.setupOccurrences = 1
	}
	if p.PlutusWorkload != nil {
		if p.Process.Arguments[0] != "json_highlevel" {
			return result, errors.New(
				"plutus workload requires the high-level generator interface",
			)
		}
		if err = p.PlutusWorkload.validate(); err == nil &&
			want != p.PlutusWorkload.GeneratorScriptSHA256 {
			err = errors.New(
				"plutus workload script digest differs from its process input",
			)
		}
		if err == nil &&
			p.Process.InputFiles[p.PlutusWorkload.SourceGeneratorPath] !=
				p.PlutusWorkload.SourceGeneratorSHA256 {
			err = errors.New(
				"plutus source generator is not a declared checksummed input",
			)
		}
		if err == nil && p.Process.InputFiles[p.PlutusWorkload.RedeemerPath] == "" {
			err = errors.New(
				"plutus workload redeemer is not a declared checksummed input",
			)
		}
		if err == nil {
			result.sessions, err = VerifyPlutusWorkloadConfig(
				raw,
				*p.PlutusWorkload,
				p.Destinations,
			)
		}
		result.setupMessage = PlutusWorkloadSetupCompleteMessage
		result.setupOccurrences = p.PlutusWorkload.SetupSteps
	}
	if err != nil {
		return verifiedGeneratorPlan{}, err
	}
	if err = validateGeneratorTracerArguments(p); err != nil {
		return verifiedGeneratorPlan{}, err
	}
	return result, nil
}

// ReplayGenerator streams captured generator JSON values through the same
// plan, setup, session and population validation used by live execution.
func ReplayGenerator(
	p GeneratorPlan,
	script []byte,
	frames io.Reader,
	interrupted bool,
) (GeneratorReplay, error) {
	var result GeneratorReplay
	if frames == nil {
		return result, errors.New(
			"reference generator replay requires a JSON frame stream",
		)
	}
	validated, err := verifyGeneratorPlan(p, script)
	if err != nil {
		return result, err
	}
	var capture GeneratorCapture
	if err = capture.configureSetup(
		validated.setupMessage,
		validated.setupOccurrences,
	); err != nil {
		return result, err
	}
	decoder := json.NewDecoder(frames)
	for {
		var raw json.RawMessage
		if err = decoder.Decode(&raw); errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return GeneratorReplay{}, err
		}
		event, observeErr := capture.Observe(raw)
		if observeErr != nil {
			return GeneratorReplay{}, observeErr
		}
		if event != nil && event.Kind == "TraceBenchTxSubDebug" {
			result.Setup = *event
		}
	}
	if interrupted {
		result.Completion, err = capture.interruptedCompletion(
			p.DeclaredOffers,
			validated.sessions,
			p.PlutusWorkload != nil,
		)
	} else {
		result.Completion, err = capture.fullCompletion(
			p.DeclaredOffers,
			p.MinimumPulls,
			p.ExpectedUnavailable,
			validated.sessions,
			nil,
		)
	}
	if err != nil {
		return GeneratorReplay{}, err
	}
	if p.PlutusWorkload != nil {
		err = capture.validatePlutusWorkload(
			p.PlutusWorkload.Workload,
			p.PlutusWorkload.Budget,
		)
	}
	if err != nil {
		return GeneratorReplay{}, err
	}
	return result, nil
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
	input, err := generatorScriptInput(p)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(input)
	if err != nil {
		return nil, err
	}
	validated, err := verifyGeneratorPlan(p, raw)
	if err != nil {
		return nil, err
	}
	g := &ReferenceGenerator{
		plan: p, sessions: validated.sessions,
		setup: make(chan GeneratorEvent, 1),
		done:  make(chan struct{}),
	}
	if err = g.capture.configureSetup(
		validated.setupMessage,
		validated.setupOccurrences,
	); err != nil {
		return nil, err
	}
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
			e.ObservedAt = time.Now()
			if err = j.Append(p.Process.Name+".generator."+e.Thread, p.Process.Generation, e.Kind, e.At, map[string]any{"artifact": record.Artifact, "frame": record.Frame, "prepared_items": len(e.Prepared)}); err != nil {
				return err
			}
			if e.Kind == "TraceBenchTxSubDebug" {
				g.setup <- *e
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

func validateGeneratorTracerArguments(p GeneratorPlan) error {
	forwardingArguments := 0
	for index, arg := range p.Process.Arguments {
		if arg == "--cardano-tracer" {
			if index+1 >= len(p.Process.Arguments) ||
				p.Process.Arguments[index+1] != p.TracerSocket {
				return errors.New(
					"generator forwarding differs from its managed tracer socket",
				)
			}
			forwardingArguments++
			continue
		}
		if strings.HasPrefix(arg, "-t") ||
			strings.HasPrefix(arg, "--cardano-tracer=") {
			return errors.New(
				"generator capture requires an explicit managed tracer socket",
			)
		}
	}
	if (p.TracerSocket == "" && forwardingArguments != 0) ||
		(p.TracerSocket != "" &&
			(!filepath.IsAbs(p.TracerSocket) || forwardingArguments != 1)) {
		return errors.New(
			"generator forwarding requires one explicit managed tracer socket",
		)
	}
	return nil
}

// WaitSetup requires the exact setup-complete source event and its controller
// receipt to precede the declared system-start boundary.
func (g *ReferenceGenerator) WaitSetup(
	ctx context.Context,
	systemStart time.Time,
) (GeneratorEvent, error) {
	check := func(event GeneratorEvent) (GeneratorEvent, error) {
		if !event.At.Before(systemStart) ||
			!event.ObservedAt.Before(systemStart) {
			return GeneratorEvent{}, errors.New(
				"reference generator setup completed at or after system start",
			)
		}
		return event, nil
	}
	select {
	case event := <-g.setup:
		return check(event)
	case <-g.done:
		select {
		case event := <-g.setup:
			return check(event)
		default:
			return GeneratorEvent{}, errors.New(
				"reference generator exited without a setup-complete marker",
			)
		}
	case <-ctx.Done():
		return GeneratorEvent{}, ctx.Err()
	}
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
		w.MinimumUTxOLovelace == 0 ||
		w.AddTxSize > math.MaxInt ||
		math.IsNaN(w.InitCooldownSeconds) ||
		math.IsInf(w.InitCooldownSeconds, 0) ||
		w.InitCooldownSeconds < 0 ||
		w.RequiredFundingOutputs == 0 || w.InitialFundingOutputs == 0 ||
		w.FundingInput == "" || w.FundingLovelace == "" ||
		w.FundingWallet == "" || w.BenchmarkWallet == "" ||
		w.DestinationWallet == "" ||
		len(w.GeneratorScriptSHA256) != 64 {
		return errors.New("incomplete value workload evidence")
	}
	if w.FundingWallet == w.BenchmarkWallet ||
		w.FundingWallet == w.DestinationWallet ||
		w.BenchmarkWallet == w.DestinationWallet {
		return errors.New("value workload wallets must be distinct")
	}
	if w.TransactionCount > ^uint64(0)/w.InputsPerTx ||
		w.RequiredFundingOutputs != w.TransactionCount*w.InputsPerTx {
		return errors.New("value workload funding population mismatch")
	}
	minimumInput, err := ValueWorkloadMinimumInput(
		w.InputsPerTx,
		w.OutputsPerTx,
		w.MinimumUTxOLovelace,
		w.FeeLovelace,
	)
	if err != nil {
		return err
	}
	splitSteps, actualFunding, err := CompileValueWorkloadSplits(
		w.RequiredFundingOutputs,
		minimumInput,
		w.FeeLovelace,
	)
	if err != nil {
		return err
	}
	if w.InitialFundingOutputs != actualFunding {
		return errors.New("value workload initial funding population mismatch")
	}
	funding, err := strconv.ParseUint(w.FundingLovelace, 10, 64)
	if err != nil {
		return errors.New("invalid value workload funding amount")
	}
	seed := splitSteps[0]
	if seed.OutputLovelace > (^uint64(0)-w.FeeLovelace)/seed.OutputsPerTx ||
		seed.OutputLovelace*seed.OutputsPerTx+w.FeeLovelace > funding {
		return errors.New(
			"value workload funding amount cannot cover its split plan",
		)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if digest != w.GeneratorScriptSHA256 {
		return errors.New("value workload generator script digest mismatch")
	}
	var commands []map[string]json.RawMessage
	if err = json.Unmarshal(raw, &commands); err != nil {
		return err
	}
	initialized := make(map[string]int)
	addIndex, submitIndex := -1, -1
	setupIndex := -1
	fundingSubmits := make([]struct {
		index     int
		arguments []json.RawMessage
	}, 0, len(splitSteps))
	delayIndices := make([]int, 0, len(splitSteps))
	for index, command := range commands {
		if len(command) != 1 {
			return errors.New(
				"generator command must contain exactly one action",
			)
		}
		if value, ok := command["InitWallet"]; ok {
			var wallet string
			if json.Unmarshal(value, &wallet) != nil || wallet == "" {
				return errors.New("invalid value workload wallet")
			}
			if _, exists := initialized[wallet]; exists {
				return errors.New("value workload initializes a wallet twice")
			}
			initialized[wallet] = index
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
			delayIndices = append(delayIndices, index)
		}
		if value, ok := command["LogMsg"]; ok {
			var message string
			if json.Unmarshal(value, &message) != nil ||
				message != ValueWorkloadSetupCompleteMessage || setupIndex >= 0 {
				return errors.New(
					"value workload has an invalid or duplicate setup-complete marker",
				)
			}
			setupIndex = index
		}
		if value, ok := command["Submit"]; ok {
			var arguments []json.RawMessage
			if json.Unmarshal(value, &arguments) != nil || len(arguments) != 4 {
				return errors.New("invalid value workload Submit action")
			}
			var mode map[string]json.RawMessage
			if string(arguments[1]) == `"LocalSocket"` {
				fundingSubmits = append(fundingSubmits, struct {
					index     int
					arguments []json.RawMessage
				}{index: index, arguments: arguments})
				continue
			}
			if json.Unmarshal(arguments[1], &mode) != nil ||
				mode["Benchmark"] == nil {
				continue
			}
			if submitIndex >= 0 {
				return errors.New(
					"value workload has multiple Benchmark submissions",
				)
			}
			if err := verifyValueWorkloadSubmit(arguments, w); err != nil {
				return err
			}
			submitIndex = index
		}
	}
	fundingInitIndex, ok := initialized[w.FundingWallet]
	if !ok || addIndex <= fundingInitIndex || submitIndex <= addIndex {
		return errors.New(
			"value workload funding and submission order mismatch",
		)
	}
	if len(fundingSubmits) != len(splitSteps) {
		return errors.New("value workload funding split count mismatch")
	}
	currentWallet := w.FundingWallet
	for index, submit := range fundingSubmits {
		if submit.index <= addIndex || submit.index >= submitIndex {
			return errors.New("value workload funding split order mismatch")
		}
		destination, splitErr := verifyValueWorkloadFundingSubmit(
			submit.arguments,
			currentWallet,
			splitSteps[index],
			w,
		)
		if splitErr != nil {
			return splitErr
		}
		walletInitIndex, exists := initialized[destination]
		if !exists || walletInitIndex >= submit.index {
			return errors.New(
				"value workload split destination is not initialized",
			)
		}
		currentWallet = destination
	}
	if currentWallet != w.BenchmarkWallet {
		return errors.New("value workload split chain misses benchmark wallet")
	}
	destinationInitIndex, ok := initialized[w.DestinationWallet]
	if !ok || destinationInitIndex >= submitIndex {
		return errors.New(
			"value workload destination wallet is not initialized",
		)
	}
	if setupIndex < 0 || setupIndex >= destinationInitIndex ||
		setupIndex >= submitIndex {
		return errors.New(
			"value workload setup-complete marker is missing or out of order",
		)
	}
	if w.InitCooldownSeconds == 0 {
		if len(delayIndices) != 0 {
			return errors.New(
				"value workload contains an undeclared startup delay",
			)
		}
		if setupIndex != fundingSubmits[len(fundingSubmits)-1].index+1 {
			return errors.New(
				"value workload setup-complete marker does not follow its final split",
			)
		}
	} else {
		if len(delayIndices) != len(fundingSubmits) {
			return errors.New("value workload splitting cooldown count mismatch")
		}
		for index := range delayIndices {
			if delayIndices[index] != fundingSubmits[index].index+1 {
				return errors.New("value workload splitting cooldown order mismatch")
			}
		}
		if setupIndex != delayIndices[len(delayIndices)-1]+1 {
			return errors.New(
				"value workload setup-complete marker does not follow its final cooldown",
			)
		}
	}
	return nil
}

// PlutusWorkloadSetupSteps returns the number of split submissions emitted by
// the pinned high-level compiler for an independent benchmark input cohort.
func PlutusWorkloadSetupSteps(transactions, inputs uint64) (uint64, error) {
	if transactions == 0 || inputs == 0 ||
		transactions > ^uint64(0)/inputs {
		return 0, errors.New("plutus workload input population is invalid")
	}
	remaining := transactions * inputs
	steps := uint64(1)
	for remaining >= 30 {
		remaining = remaining/30 + boolToUint64(remaining%30 != 0)
		steps++
	}
	return steps, nil
}

func boolToUint64(value bool) uint64 {
	if value {
		return 1
	}
	return 0
}

type plutusGeneratorTarget struct {
	Name    string `json:"name"`
	Address string `json:"addr"`
	Port    uint16 `json:"port"`
}

type plutusHighLevelConfig struct {
	DebugMode             bool                    `json:"debugMode"`
	TransactionCount      uint64                  `json:"tx_count"`
	TransactionsPerSecond json.Number             `json:"tps"`
	InputsPerTx           uint64                  `json:"inputs_per_tx"`
	OutputsPerTx          uint64                  `json:"outputs_per_tx"`
	FeeLovelace           uint64                  `json:"tx_fee"`
	MinimumUTxOLovelace   uint64                  `json:"min_utxo_value"`
	AddTxSize             uint64                  `json:"add_tx_size"`
	InitCooldownSeconds   float64                 `json:"init_cooldown"`
	Era                   string                  `json:"era"`
	NodeConfigFile        string                  `json:"nodeConfigFile"`
	SigningKey            string                  `json:"sigKey"`
	LocalNodeSocketPath   string                  `json:"localNodeSocketPath"`
	SubmissionProtocol    json.RawMessage         `json:"submissionEndpointProtocol"`
	SubmissionURI         json.RawMessage         `json:"submissionEndpointURI"`
	TargetNodes           []plutusGeneratorTarget `json:"targetNodes"`
	Plutus                struct {
		Type   string `json:"type"`
		Script struct {
			Left string `json:"Left"`
		} `json:"script"`
		Datum               json.RawMessage `json:"datum"`
		Redeemer            string          `json:"redeemer"`
		LimitExecutionMem   json.RawMessage `json:"limitExecutionMem"`
		LimitExecutionSteps json.RawMessage `json:"limitExecutionSteps"`
	} `json:"plutus"`
}

func decodePlutusHighLevelConfig(raw []byte) (plutusHighLevelConfig, error) {
	var config plutusHighLevelConfig
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return config, err
	}
	required := []string{
		"debugMode", "tx_count", "tps", "inputs_per_tx",
		"outputs_per_tx", "tx_fee", "min_utxo_value", "add_tx_size",
		"init_cooldown", "era", "plutus", "nodeConfigFile", "sigKey",
		"localNodeSocketPath", "targetNodes",
		"submissionEndpointProtocol", "submissionEndpointURI",
	}
	if len(fields) != len(required) {
		return config, errors.New(
			"plutus workload high-level config differs from the pinned schema",
		)
	}
	for _, name := range required {
		if _, ok := fields[name]; !ok {
			return config, errors.New(
				"plutus workload high-level config lacks a pinned field",
			)
		}
	}
	var plutusFields map[string]json.RawMessage
	if err := json.Unmarshal(fields["plutus"], &plutusFields); err != nil ||
		len(plutusFields) != 6 {
		return config, errors.New(
			"plutus workload declaration differs from the pinned schema",
		)
	}
	for _, name := range []string{
		"type", "script", "datum", "redeemer",
		"limitExecutionMem", "limitExecutionSteps",
	} {
		if _, ok := plutusFields[name]; !ok {
			return config, errors.New(
				"plutus workload declaration lacks a pinned field",
			)
		}
	}
	var scriptFields map[string]json.RawMessage
	if err := json.Unmarshal(
		plutusFields["script"],
		&scriptFields,
	); err != nil || len(scriptFields) != 1 || scriptFields["Left"] == nil {
		return config, errors.New(
			"plutus workload script has an unsupported source shape",
		)
	}
	var targetFields []map[string]json.RawMessage
	if err := json.Unmarshal(fields["targetNodes"], &targetFields); err != nil {
		return config, err
	}
	for _, target := range targetFields {
		if len(target) != 3 || target["name"] == nil ||
			target["addr"] == nil || target["port"] == nil {
			return config, errors.New(
				"plutus workload target differs from the pinned schema",
			)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&config); err != nil {
		return config, err
	}
	return config, nil
}

func validatePlutusConfigSemantics(
	config plutusHighLevelConfig,
	w PlutusWorkloadEvidence,
) error {
	rate, ok := new(big.Rat).SetString(config.TransactionsPerSecond.String())
	wantRate, wantOK := new(big.Rat).SetString(
		w.Workload.TransactionsPerSecond,
	)
	if !ok || !wantOK || rate.Cmp(wantRate) != 0 || config.DebugMode ||
		config.TransactionCount != w.Workload.TransactionCount ||
		config.InputsPerTx != w.Workload.InputsPerTx ||
		config.OutputsPerTx != w.Workload.OutputsPerTx ||
		config.FeeLovelace != w.Workload.FeeLovelace ||
		config.MinimumUTxOLovelace != w.MinimumUTxOLovelace ||
		config.AddTxSize != w.AddTxSize ||
		config.InitCooldownSeconds != w.InitCooldownSeconds ||
		config.Era != "Conway" || config.Plutus.Type != w.Workload.Type ||
		config.Plutus.Script.Left != w.Workload.Script {
		return errors.New(
			"plutus workload config differs from its resolved semantics",
		)
	}
	for _, optional := range []json.RawMessage{
		config.SubmissionProtocol,
		config.SubmissionURI,
		config.Plutus.Datum,
		config.Plutus.LimitExecutionMem,
		config.Plutus.LimitExecutionSteps,
	} {
		if string(optional) != "null" {
			return errors.New(
				"plutus workload enables an unsupported high-level option",
			)
		}
	}
	return nil
}

// RenderPlutusWorkloadConfig verifies the immutable pinned Workbench artifact
// and derives a separate live config with only environment-owned paths and
// endpoints replaced.
func RenderPlutusWorkloadConfig(
	raw []byte,
	w PlutusWorkloadEvidence,
	destinations []GeneratorDestination,
) ([]byte, error) {
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if digest != w.SourceGeneratorSHA256 {
		return nil, errors.New("plutus source generator config digest mismatch")
	}
	config, err := decodePlutusHighLevelConfig(raw)
	if err != nil {
		return nil, err
	}
	if err = validatePlutusConfigSemantics(config, w); err != nil {
		return nil, err
	}
	if config.NodeConfigFile != "../node-0/config.json" ||
		config.LocalNodeSocketPath != "../node-0/node.socket" ||
		config.SigningKey != "../genesis/utxo-keys/utxo1/utxo.skey" ||
		config.Plutus.Redeemer != "plutus-redeemer.json" {
		return nil, errors.New(
			"plutus source generator paths differ from pinned Workbench layout",
		)
	}
	if len(config.TargetNodes) != len(destinations) || len(destinations) == 0 {
		return nil, errors.New(
			"plutus source destinations differ from the live topology",
		)
	}
	for i, target := range config.TargetNodes {
		name := destinations[i].ProfileName
		if name == "" {
			name = destinations[i].Target
		}
		if target.Name != name || target.Address == "" || target.Port == 0 {
			return nil, errors.New(
				"plutus source destinations differ from pinned Workbench order",
			)
		}
	}
	config.NodeConfigFile = w.NodeConfigFile
	config.LocalNodeSocketPath = w.LocalNodeSocketPath
	config.SigningKey = w.SigningKey
	config.Plutus.Redeemer = w.RedeemerPath
	config.TargetNodes = make([]plutusGeneratorTarget, len(destinations))
	for i, destination := range destinations {
		host, port, splitErr := net.SplitHostPort(destination.Endpoint)
		if splitErr != nil {
			return nil, splitErr
		}
		number, parseErr := strconv.ParseUint(port, 10, 16)
		if parseErr != nil || number == 0 {
			return nil, errors.New("invalid live Plutus destination port")
		}
		name := destination.ProfileName
		if name == "" {
			name = destination.Target
		}
		config.TargetNodes[i] = plutusGeneratorTarget{
			Name: name, Address: host, Port: uint16(number),
		}
	}
	derived, err := json.MarshalIndent(config, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(derived, '\n'), nil
}

// VerifyPlutusWorkloadConfig binds an exact json_highlevel artifact to the
// resolved profile, managed live paths, and ordered Workbench destinations.
func VerifyPlutusWorkloadConfig(
	raw []byte,
	w PlutusWorkloadEvidence,
	destinations []GeneratorDestination,
) (uint64, error) {
	if err := w.validate(); err != nil {
		return 0, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if digest != w.GeneratorScriptSHA256 {
		return 0, errors.New("plutus workload generator config digest mismatch")
	}
	config, err := decodePlutusHighLevelConfig(raw)
	if err != nil {
		return 0, err
	}
	if err = validatePlutusConfigSemantics(config, w); err != nil {
		return 0, err
	}
	if config.NodeConfigFile != w.NodeConfigFile ||
		config.SigningKey != w.SigningKey ||
		config.LocalNodeSocketPath != w.LocalNodeSocketPath ||
		config.Plutus.Redeemer != w.RedeemerPath {
		return 0, errors.New(
			"plutus workload script or redeemer differs from its resolved profile",
		)
	}
	if len(config.TargetNodes) != len(destinations) || len(destinations) == 0 {
		return 0, errors.New(
			"plutus workload destinations differ from their declared targets",
		)
	}
	for i, target := range config.TargetNodes {
		endpoint := net.JoinHostPort(
			target.Address,
			strconv.FormatUint(uint64(target.Port), 10),
		)
		name := destinations[i].ProfileName
		if name == "" {
			name = destinations[i].Target
		}
		if target.Name != name || endpoint != destinations[i].Endpoint {
			return 0, errors.New(
				"plutus workload destinations differ from their declared targets",
			)
		}
	}
	redeemerRaw, err := os.ReadFile(w.RedeemerPath)
	if err != nil {
		return 0, err
	}
	redeemer, err := normalizeJSON(redeemerRaw)
	if err != nil || !bytes.Equal(redeemer, w.Workload.Redeemer) {
		return 0, errors.New(
			"plutus workload redeemer input differs from its resolved profile",
		)
	}
	steps, err := PlutusWorkloadSetupSteps(
		w.Workload.TransactionCount,
		w.Workload.InputsPerTx,
	)
	if err != nil || steps != w.SetupSteps {
		return 0, errors.New("plutus workload setup boundary is invalid")
	}
	return uint64(len(destinations)), nil
}

func verifyValueWorkloadFundingSubmit(
	arguments []json.RawMessage,
	source string,
	step ValueWorkloadSplitStep,
	w ValueWorkloadEvidence,
) (string, error) {
	var parameters struct {
		Fee       *uint64 `json:"txParamFee"`
		AddTxSize *uint64 `json:"txParamAddTxSize"`
		TTL       *uint64 `json:"txParamTTL"`
	}
	if err := json.Unmarshal(arguments[2], &parameters); err != nil ||
		parameters.Fee == nil || parameters.AddTxSize == nil ||
		parameters.TTL == nil || *parameters.Fee != w.FeeLovelace ||
		*parameters.AddTxSize != w.AddTxSize || *parameters.TTL != w.TTL {
		return "", errors.New(
			"value workload funding transaction parameters mismatch",
		)
	}
	var generator map[string]json.RawMessage
	if err := json.Unmarshal(arguments[3], &generator); err != nil {
		return "", err
	}
	if step.OutputLovelace != 0 {
		return verifyValueWorkloadSeedSplit(generator, source, step)
	}
	return verifyValueWorkloadFullSplit(generator, source, step)
}

func verifyValueWorkloadSeedSplit(
	generator map[string]json.RawMessage,
	source string,
	step ValueWorkloadSplitStep,
) (string, error) {
	var arguments []json.RawMessage
	if err := json.Unmarshal(generator["Split"], &arguments); err != nil ||
		len(arguments) != 4 {
		return "", errors.New("invalid value workload seed Split generator")
	}
	var wallet string
	var pay, change map[string][]string
	var values []uint64
	if json.Unmarshal(arguments[0], &wallet) != nil || wallet != source ||
		json.Unmarshal(arguments[1], &pay) != nil ||
		json.Unmarshal(arguments[2], &change) != nil ||
		json.Unmarshal(arguments[3], &values) != nil ||
		len(pay["PayToAddr"]) != 2 || pay["PayToAddr"][0] != "faucet" ||
		len(change["PayToAddr"]) != 2 ||
		change["PayToAddr"][0] != "faucet" ||
		change["PayToAddr"][1] != source ||
		uint64(len(values)) != step.OutputsPerTx {
		return "", errors.New("value workload seed Split flow mismatch")
	}
	for _, value := range values {
		if value != step.OutputLovelace {
			return "", errors.New("value workload seed Split value mismatch")
		}
	}
	return pay["PayToAddr"][1], nil
}

func verifyValueWorkloadFullSplit(
	generator map[string]json.RawMessage,
	source string,
	step ValueWorkloadSplitStep,
) (string, error) {
	var take []json.RawMessage
	if err := json.Unmarshal(generator["Take"], &take); err != nil ||
		len(take) != 2 {
		return "", errors.New("invalid value workload funding Take generator")
	}
	var transactions uint64
	var cycle map[string]json.RawMessage
	if json.Unmarshal(take[0], &transactions) != nil ||
		transactions != step.Transactions ||
		json.Unmarshal(take[1], &cycle) != nil {
		return "", errors.New("value workload funding Take count mismatch")
	}
	var split map[string]json.RawMessage
	if err := json.Unmarshal(cycle["Cycle"], &split); err != nil {
		return "", err
	}
	var arguments []json.RawMessage
	if err := json.Unmarshal(split["SplitN"], &arguments); err != nil ||
		len(arguments) != 3 {
		return "", errors.New("invalid value workload funding SplitN generator")
	}
	var wallet string
	var pay map[string][]string
	var outputs uint64
	if json.Unmarshal(arguments[0], &wallet) != nil || wallet != source ||
		json.Unmarshal(arguments[1], &pay) != nil ||
		json.Unmarshal(arguments[2], &outputs) != nil ||
		len(pay["PayToAddr"]) != 2 || pay["PayToAddr"][0] != "faucet" ||
		outputs != step.OutputsPerTx {
		return "", errors.New("value workload funding SplitN flow mismatch")
	}
	return pay["PayToAddr"][1], nil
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
		source != w.BenchmarkWallet ||
		len(pay["PayToAddr"]) != 2 || pay["PayToAddr"][0] != "faucet" ||
		pay["PayToAddr"][1] != w.DestinationWallet ||
		inputs != w.InputsPerTx || outputs != w.OutputsPerTx ||
		string(ntoMArguments[5]) != "null" {
		return errors.New("value workload NtoM flow mismatch")
	}
	if w.AddTxSize == 0 {
		if string(ntoMArguments[4]) != "null" {
			return errors.New(
				"value workload unexpectedly enables metadata padding",
			)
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

func verifyGeneratorScriptTargets(
	raw []byte,
	destinations []GeneratorDestination,
) (uint64, error) {
	if len(destinations) == 0 {
		return 0, errors.New("generator lacks declared destinations")
	}
	expected := make([]string, len(destinations))
	uniqueTargets := make(map[string]struct{}, len(destinations))
	uniqueEndpoints := make(map[string]struct{}, len(destinations))
	profileNames := make([]string, len(destinations))
	hasProfileNames := false
	for i, destination := range destinations {
		if destination.Target == "" {
			return 0, errors.New("generator has an unnamed destination")
		}
		if _, _, err := net.SplitHostPort(destination.Endpoint); err != nil {
			return 0, err
		}
		if _, ok := uniqueTargets[destination.Target]; ok {
			return 0, errors.New("generator has duplicate destination targets")
		}
		if _, ok := uniqueEndpoints[destination.Endpoint]; ok {
			return 0, errors.New(
				"generator has duplicate destination endpoints",
			)
		}
		uniqueTargets[destination.Target] = struct{}{}
		uniqueEndpoints[destination.Endpoint] = struct{}{}
		expected[i] = destination.Endpoint
		profileNames[i] = destination.ProfileName
		hasProfileNames = hasProfileNames || destination.ProfileName != ""
	}
	if hasProfileNames {
		for i, name := range profileNames {
			if name == "" ||
				i > 0 && strings.Compare(profileNames[i-1], name) >= 0 {
				return 0, errors.New(
					"generator destinations differ from pinned Workbench profile order",
				)
			}
		}
	}
	var commands []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &commands); err != nil {
		return 0, err
	}
	var targets []string
	for _, command := range commands {
		submit, ok := command["Submit"]
		if !ok {
			continue
		}
		var arguments []json.RawMessage
		if err := json.Unmarshal(submit, &arguments); err != nil ||
			len(arguments) != 4 {
			return 0, errors.New("invalid generator Submit action")
		}
		var destination map[string]json.RawMessage
		if err := json.Unmarshal(arguments[1], &destination); err != nil {
			return 0, err
		}
		benchmark, ok := destination["Benchmark"]
		if !ok {
			continue
		}
		if targets != nil {
			return 0, errors.New(
				"generator script has multiple Benchmark submissions",
			)
		}
		var parameters []json.RawMessage
		if err := json.Unmarshal(benchmark, &parameters); err != nil ||
			len(parameters) != 3 {
			return 0, errors.New("invalid generator Benchmark destination")
		}
		var declared []struct {
			Address string `json:"addr"`
			Port    uint16 `json:"port"`
		}
		if err := json.Unmarshal(parameters[0], &declared); err != nil ||
			len(declared) == 0 {
			return 0, errors.New(
				"generator Benchmark lacks target endpoints",
			)
		}
		targets = make([]string, 0, len(declared))
		for _, target := range declared {
			if target.Address == "" || target.Port == 0 {
				return 0, errors.New(
					"invalid generator Benchmark target endpoint",
				)
			}
			targets = append(targets, net.JoinHostPort(
				target.Address,
				strconv.FormatUint(uint64(target.Port), 10),
			))
		}
	}
	if targets == nil {
		return 0, errors.New(
			"generator script has no verified Benchmark submission",
		)
	}
	unique := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		if _, ok := unique[target]; ok {
			return 0, errors.New(
				"generator Benchmark has duplicate target endpoints",
			)
		}
		unique[target] = struct{}{}
	}
	if !slices.Equal(targets, expected) {
		return 0, errors.New(
			"generator script destinations differ from their declared targets",
		)
	}
	return uint64(len(targets)), nil
}

// Interrupt stops the exact owned generator after a selected-chain target is
// observed. Finish classifies the result as interrupted only when Stop actually
// delivers SIGTERM through the owned pidfd.
func (g *ReferenceGenerator) Interrupt(
	ctx context.Context,
	observedAt time.Time,
) error {
	if g.Process == nil || observedAt.IsZero() {
		return errors.New(
			"reference generator interruption lacks its owned process or observation time",
		)
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return errors.New(
			"reference generator interruption requires a shutdown deadline",
		)
	}
	g.interruptMu.Lock()
	if g.interrupt != nil {
		g.interruptMu.Unlock()
		return errors.New("reference generator interruption is already requested")
	}
	request := &generatorInterruption{
		observedAt: observedAt,
		stopped:    make(chan error, 1),
	}
	g.interrupt = request
	g.interruptMu.Unlock()
	err := g.Process.Stop(ctx)
	request.stopped <- err
	close(request.stopped)
	return err
}

// Finish checks the source barrier after all submission workers and complete
// pipe capture. Natural completion retains the full fixed-window population
// and summary contract; an owned interruption verifies the captured prefix.
func (g *ReferenceGenerator) Finish(
	ctx context.Context,
	windowEnd time.Time,
) (GeneratorCompletion, error) {
	defer close(g.done)
	waitErr := g.Process.Wait(ctx)
	g.interruptMu.Lock()
	interruption := g.interrupt
	g.interruptMu.Unlock()
	if interruption == nil {
		return g.finishComplete(waitErr, windowEnd)
	}
	stopErr := <-interruption.stopped
	if !g.Process.OwnerStopInitiated() {
		return g.finishComplete(waitErr, windowEnd)
	}
	if stopErr != nil {
		return GeneratorCompletion{}, stopErr
	}
	if !g.Process.CompletedBefore(windowEnd) {
		return GeneratorCompletion{}, errors.New(
			"interrupted reference generator did not finish execution and capture inside its fixed offer window",
		)
	}
	if err := g.verifyStderrIntegrity(); err != nil {
		return GeneratorCompletion{}, err
	}
	completion, fullErr := g.capture.fullCompletion(
		g.plan.DeclaredOffers,
		g.plan.MinimumPulls,
		g.plan.ExpectedUnavailable,
		g.sessions,
		nil,
	)
	if fullErr == nil && completion.SummaryAt != nil &&
		completion.SummaryAt.Before(interruption.observedAt) {
		if g.plan.PlutusWorkload != nil {
			if err := g.capture.validatePlutusWorkload(
				g.plan.PlutusWorkload.Workload,
				g.plan.PlutusWorkload.Budget,
			); err != nil {
				return GeneratorCompletion{}, err
			}
		}
		return completion, nil
	}
	if !interruption.observedAt.Before(windowEnd) {
		return GeneratorCompletion{}, errors.New(
			"reference generator interruption was not observed inside its fixed offer window",
		)
	}
	completion, err := g.capture.interruptedCompletion(
		g.plan.DeclaredOffers,
		g.sessions,
		g.plan.PlutusWorkload != nil,
	)
	if err != nil {
		return GeneratorCompletion{}, err
	}
	if g.plan.PlutusWorkload != nil {
		if err = g.capture.validatePlutusWorkload(
			g.plan.PlutusWorkload.Workload,
			g.plan.PlutusWorkload.Budget,
		); err != nil {
			return GeneratorCompletion{}, err
		}
	}
	return completion, nil
}

func (g *ReferenceGenerator) finishComplete(
	waitErr error,
	windowEnd time.Time,
) (GeneratorCompletion, error) {
	if waitErr != nil {
		return GeneratorCompletion{}, waitErr
	}
	if !g.Process.CompletedBefore(windowEnd) {
		return GeneratorCompletion{}, errors.New(
			"reference generator did not finish execution and capture inside its fixed offer window",
		)
	}
	if err := g.verifyStderrIntegrity(); err != nil {
		return GeneratorCompletion{}, err
	}
	completion, err := g.capture.fullCompletion(
		g.plan.DeclaredOffers,
		g.plan.MinimumPulls,
		g.plan.ExpectedUnavailable,
		g.sessions,
		nil,
	)
	if err != nil {
		return GeneratorCompletion{}, err
	}
	if g.plan.PlutusWorkload != nil {
		if err = g.capture.validatePlutusWorkload(
			g.plan.PlutusWorkload.Workload,
			g.plan.PlutusWorkload.Budget,
		); err != nil {
			return GeneratorCompletion{}, err
		}
	}
	return completion, nil
}

// Reference stdout rendering/write failures are reported on stderr even when
// the generator continues, so they independently invalidate the recording.
func (g *ReferenceGenerator) verifyStderrIntegrity() error {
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
	return nil
}
