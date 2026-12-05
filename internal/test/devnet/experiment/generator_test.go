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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func generatorTrace(
	t *testing.T,
	kind, thread string,
	ids []string,
	summary any,
) []byte {
	t.Helper()
	data := map[string]any{"kind": kind}
	if ids != nil {
		data["txIds"] = ids
	}
	if summary != nil {
		data["summary"] = summary
	}
	raw, err := json.Marshal(
		map[string]any{
			"at":     "2026-09-22T21:53:41.515994309Z",
			"ns":     "Benchmark",
			"thread": thread,
			"data":   data,
		},
	)
	require.NoError(t, err)
	return raw
}

func TestGeneratorForwardingRequiresExactManagedSocket(t *testing.T) {
	t.Parallel()
	socket := filepath.Join(t.TempDir(), "tracer.socket")
	plan := GeneratorPlan{
		Process: ProcessSpec{Arguments: []string{
			"json", "/inputs/generator.json", "--cardano-tracer", socket,
		}},
		TracerSocket: socket,
	}
	require.NoError(t, validateGeneratorTracerArguments(plan))

	for name, mutate := range map[string]func(*GeneratorPlan){
		"undeclared": func(plan *GeneratorPlan) { plan.TracerSocket = "" },
		"different":  func(plan *GeneratorPlan) { plan.TracerSocket += ".other" },
		"duplicate": func(plan *GeneratorPlan) {
			plan.Process.Arguments = append(
				plan.Process.Arguments,
				"--cardano-tracer",
				plan.TracerSocket,
			)
		},
		"short flag": func(plan *GeneratorPlan) {
			plan.Process.Arguments = []string{
				"json", "/inputs/generator.json", "-t", socket,
			}
		},
		"short attached": func(plan *GeneratorPlan) {
			plan.Process.Arguments = []string{
				"json", "/inputs/generator.json", "-t" + socket,
			}
		},
		"short attached equals": func(plan *GeneratorPlan) {
			plan.Process.Arguments = []string{
				"json", "/inputs/generator.json", "-t=" + socket,
			}
		},
		"managed plus attached short": func(plan *GeneratorPlan) {
			plan.Process.Arguments = append(
				plan.Process.Arguments,
				"-t"+socket+".other",
			)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			candidate := plan
			candidate.Process.Arguments = slices.Clone(plan.Process.Arguments)
			mutate(&candidate)
			require.Error(t, validateGeneratorTracerArguments(candidate))
		})
	}

	for _, argument := range []string{"-t" + socket, "-t=" + socket} {
		unmanaged := GeneratorPlan{Process: ProcessSpec{Arguments: []string{
			"json", "/inputs/generator.json", argument,
		}}}
		require.Error(t, validateGeneratorTracerArguments(unmanaged))
	}
}

func generatorDebugTrace(t *testing.T, message string) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"at":     "2026-09-22T21:53:41.515994309Z",
		"thread": "control",
		"data": map[string]any{
			"kind": "TraceBenchTxSubDebug",
			"msg":  message,
		},
	})
	require.NoError(t, err)
	return raw
}

func generatorReplayFixture(
	t *testing.T,
) (GeneratorPlan, []byte, string) {
	t.Helper()
	const input = "/inputs/generator.json"
	script := []byte(
		`[{"Submit":["Conway",{"Benchmark":[[{"addr":"127.0.0.1","port":5101}],1,1]}, {}, {}]},{"WaitBenchmark":[]}]`,
	)
	digest := fmt.Sprintf("%x", sha256.Sum256(script))
	return GeneratorPlan{
		Process: ProcessSpec{
			Arguments:  []string{"json", input},
			InputFiles: map[string]string{input: digest},
		},
		Target:         "node-0",
		Endpoint:       "127.0.0.1:5101",
		Destinations:   []GeneratorDestination{{Target: "node-0", Endpoint: "127.0.0.1:5101"}},
		DeclaredOffers: 1,
		MinimumPulls:   1,
	}, script, fmt.Sprintf("%064x", 1)
}

func generatorReplayFrames(records ...[]byte) io.Reader {
	readers := make([]io.Reader, 0, len(records)*2)
	for _, record := range records {
		readers = append(readers, bytes.NewReader(record), strings.NewReader("\n"))
	}
	return io.MultiReader(readers...)
}

func generatorReplayPopulation(
	t *testing.T,
	id string,
	withSummary bool,
) [][]byte {
	t.Helper()
	records := [][]byte{
		generatorDebugTrace(t, ValueWorkloadSetupCompleteMessage),
		generatorTrace(t, "SubmissionClientReplyTxIds", "worker", []string{id}, nil),
		generatorTrace(t, "SubmissionClientUnAcked", "worker", []string{id}, nil),
		generatorTrace(t, "TraceBenchTxSubServReq", "worker", []string{id}, nil),
	}
	if withSummary {
		records = append(records, generatorTrace(
			t,
			"TraceBenchTxSubSummary",
			"control",
			nil,
			map[string]any{
				"ssTxSent":        1,
				"ssTxUnavailable": 0,
				"ssElapsed":       1,
				"ssThreadwiseTps": []float64{1},
				"ssFailures":      []string{},
			},
		))
	}
	return records
}

func TestReplayGeneratorVerifiesNaturalCompletionAndSetup(t *testing.T) {
	t.Parallel()
	plan, script, id := generatorReplayFixture(t)
	replay, err := ReplayGenerator(
		plan,
		script,
		generatorReplayFrames(generatorReplayPopulation(t, id, true)...),
		false,
	)
	require.NoError(t, err)
	require.Equal(t, "TraceBenchTxSubDebug", replay.Setup.Kind)
	require.Equal(t, "control", replay.Setup.Thread)
	require.False(t, replay.Setup.At.IsZero())
	require.Equal(t, []string{id}, replay.Completion.OfferIDs)
	require.EqualValues(t, 1, replay.Completion.Pulls)
	require.EqualValues(t, 1, replay.Completion.Prepared)
	require.Zero(t, replay.Completion.Unavailable)
	require.False(t, replay.Completion.Interrupted)
	require.NotNil(t, replay.Completion.SummaryAt)
}

func TestReplayGeneratorVerifiesInterruptedPrefix(t *testing.T) {
	t.Parallel()
	plan, script, id := generatorReplayFixture(t)
	records := generatorReplayPopulation(t, id, false)
	replay, err := ReplayGenerator(
		plan,
		script,
		generatorReplayFrames(records...),
		true,
	)
	require.NoError(t, err)
	require.True(t, replay.Completion.Interrupted)
	require.Equal(t, []string{id}, replay.Completion.OfferIDs)
	require.Nil(t, replay.Completion.SummaryAt)

	_, err = ReplayGenerator(
		plan,
		script,
		generatorReplayFrames(records...),
		false,
	)
	require.ErrorContains(t, err, "summary")

	_, err = ReplayGenerator(
		plan,
		script,
		generatorReplayFrames(generatorReplayPopulation(t, id, true)...),
		true,
	)
	require.ErrorContains(t, err, "completed summary")
}

func TestReplayGeneratorFailsClosedOnUnboundOrIncompleteEvidence(
	t *testing.T,
) {
	t.Parallel()
	plan, script, id := generatorReplayFixture(t)
	complete := generatorReplayPopulation(t, id, true)

	for name, test := range map[string]struct {
		script  []byte
		records [][]byte
		want    string
	}{
		"script digest": {
			script:  append(append([]byte(nil), script...), '\n'),
			records: complete,
			want:    "digest differs",
		},
		"truncated frame": {
			script: script,
			records: [][]byte{
				generatorDebugTrace(t, ValueWorkloadSetupCompleteMessage),
				[]byte(`{"at":`),
			},
			want: "unexpected EOF",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := ReplayGenerator(
				plan,
				test.script,
				generatorReplayFrames(test.records...),
				false,
			)
			require.ErrorContains(t, err, test.want)
		})
	}
	replay, err := ReplayGenerator(
		plan,
		script,
		generatorReplayFrames(complete[1:]...),
		false,
	)
	require.NoError(t, err)
	require.True(t, replay.Setup.At.IsZero())

	twoSessionScript := []byte(strings.Replace(
		string(script),
		`{"addr":"127.0.0.1","port":5101}`,
		`{"addr":"127.0.0.1","port":5101},{"addr":"127.0.0.1","port":5102}`,
		1,
	))
	twoSessionPlan := plan
	twoSessionPlan.Destinations = append(
		slices.Clone(plan.Destinations),
		GeneratorDestination{Target: "node-1", Endpoint: "127.0.0.1:5102"},
	)
	twoSessionPlan.Process.InputFiles = map[string]string{
		plan.Process.Arguments[1]: fmt.Sprintf(
			"%x",
			sha256.Sum256(twoSessionScript),
		),
	}
	_, err = ReplayGenerator(
		twoSessionPlan,
		twoSessionScript,
		generatorReplayFrames(complete...),
		false,
	)
	require.ErrorContains(t, err, "session population")

	_, err = ReplayGenerator(plan, script, nil, false)
	require.ErrorContains(t, err, "JSON frame stream")
}

func plutusBudgetFixture() map[string]any {
	return map[string]any{
		"budgetPerBlock": map[string]any{
			"memory": 62_000_000,
			"steps":  uint64(20_000_000_000),
		},
		"budgetPerTx": map[string]any{
			"memory": 14_000_000,
			"steps":  uint64(10_000_000_000),
		},
		"budgetPerTxInput": map[string]any{
			"memory": 14_000_000,
			"steps":  uint64(10_000_000_000),
		},
		"budgetStrategy": map[string]any{
			"tag": "TargetTxExpenditure",
		},
		"budgetTarget": map[string]any{
			"memory": 14_000_000,
			"steps":  uint64(10_000_000_000),
		},
		"scriptId":            "fallback: Loop.plutus",
		"scriptArgDatum":      map[string]any{"int": 0},
		"scriptArgRedeemer":   map[string]any{"int": 1_003_777},
		"loopCounter":         3_777,
		"loopLimitingFactors": []string{"ExceededMemoryLimit"},
		"budgetUsedPerTxInput": map[string]any{
			"memory": 13_999_476,
			"steps":  uint64(3_104_924_739),
		},
		"projectedBudgetUnusedPerBlock": map[string]any{
			"memory": 6_002_096,
			"steps":  uint64(7_580_301_044),
		},
		"projectedBudgetUnusedPerTx": map[string]any{
			"memory": 524,
			"steps":  uint64(6_895_075_261),
		},
		"projectedTxPerBlock":    4,
		"projectedLoopsPerBlock": 15_108,
		"projectedTxSize":        533,
		"projectedTxFee":         1_214_868,
		"messageStrategy":        "maxing out loops for tx budget was indicated",
		"messageId":              "txbudget",
	}
}

func decodedPlutusBudgetFixture(t *testing.T) PlutusBudgetSummary {
	t.Helper()
	raw, err := json.Marshal(plutusBudgetFixture())
	require.NoError(t, err)
	var result PlutusBudgetSummary
	require.NoError(t, json.Unmarshal(raw, &result))
	return result
}

func TestGeneratorScriptBindsEveryActualNtNDestination(t *testing.T) {
	t.Parallel()
	destinations := []GeneratorDestination{{
		Target: "node-0", Endpoint: "127.0.0.1:5101",
	}}
	raw := []byte(
		`[{"Submit":["Conway",{"Benchmark":[[{"addr":"127.0.0.1","port":5101}],1,1]}, {}, {}]},{"WaitBenchmark":[]}]`,
	)
	sessions, err := verifyGeneratorScriptTargets(raw, destinations)
	require.NoError(t, err)
	require.EqualValues(t, 1, sessions)
	missingAddress := strings.Replace(
		string(raw),
		`"addr":"127.0.0.1"`,
		`"addr":""`,
		1,
	)
	_, err = verifyGeneratorScriptTargets(
		[]byte(missingAddress),
		destinations,
	)
	require.ErrorContains(t, err, "invalid")
	_, err = verifyGeneratorScriptTargets(raw, []GeneratorDestination{{
		Target: "node-1", Endpoint: "127.0.0.1:5102",
	}})
	require.ErrorContains(t, err, "destination")
	multiple := strings.Replace(
		string(raw),
		`"port":5101}`,
		`"port":5101},{"addr":"127.0.0.1","port":5102}`,
		1,
	)
	multipleDestinations := []GeneratorDestination{
		{Target: "node-0", Endpoint: "127.0.0.1:5101"},
		{Target: "node-1", Endpoint: "127.0.0.1:5102"},
	}
	sessions, err = verifyGeneratorScriptTargets(
		[]byte(multiple),
		multipleDestinations,
	)
	require.NoError(t, err)
	require.EqualValues(t, 2, sessions)
	reversed := strings.Replace(
		multiple,
		`{"addr":"127.0.0.1","port":5101},{"addr":"127.0.0.1","port":5102}`,
		`{"addr":"127.0.0.1","port":5102},{"addr":"127.0.0.1","port":5101}`,
		1,
	)
	_, err = verifyGeneratorScriptTargets(
		[]byte(reversed),
		[]GeneratorDestination{
			{
				Target:      "node-1",
				Endpoint:    "127.0.0.1:5102",
				ProfileName: "node-1",
			},
			{
				Target:      "node-0",
				Endpoint:    "127.0.0.1:5101",
				ProfileName: "node-0",
			},
		},
	)
	require.ErrorContains(t, err, "pinned Workbench profile order")
	_, err = verifyGeneratorScriptTargets(
		[]byte(multiple),
		[]GeneratorDestination{
			multipleDestinations[1],
			multipleDestinations[0],
		},
	)
	require.ErrorContains(t, err, "destinations differ")
	duplicate := strings.Replace(
		string(raw),
		`"port":5101}`,
		`"port":5101},{"addr":"127.0.0.1","port":5101}`,
		1,
	)
	sessions, err = verifyGeneratorScriptTargets(
		[]byte(duplicate),
		destinations,
	)
	require.ErrorContains(t, err, "duplicate")
	_, err = verifyGeneratorScriptTargets(
		[]byte(`[{"WaitBenchmark":[]}]`),
		destinations,
	)
	require.ErrorContains(t, err, "no verified")
	twice := []byte(
		`[{"Submit":["Conway",{"Benchmark":[[{"addr":"127.0.0.1","port":5101}],1,1]}, {}, {}]},{"Submit":["Conway",{"Benchmark":[[{"addr":"127.0.0.1","port":5101}],1,1]}, {}, {}]},{"WaitBenchmark":[]}]`,
	)
	_, err = verifyGeneratorScriptTargets(twice, destinations)
	require.ErrorContains(t, err, "multiple Benchmark submissions")
}

func TestValueWorkloadEvidenceBindsResolvedGeneratorScript(t *testing.T) {
	t.Parallel()
	raw := []byte(
		`[{"InitWallet":"funds"},{"AddFund":["Conway","funds","abc#0",123,"faucet"]},{"InitWallet":"benchmark-inputs"},{"Submit":["Conway","LocalSocket",{"txParamFee":9,"txParamAddTxSize":64,"txParamTTL":88},{"Split":["funds",{"PayToAddr":["faucet","benchmark-inputs"]},{"PayToAddr":["faucet","funds"]},[7,7,7,7,7,7,7,7,7,7,7,7,7,7]]}]},{"Delay":1.25},{"LogMsg":"IO value workload setup complete"},{"InitWallet":"done"},{"Submit":["Conway",{"Benchmark":[[{"addr":"127.0.0.1","port":5101}],2.5,7]},{"txParamFee":9,"txParamAddTxSize":64,"txParamTTL":88},{"Take":[7,{"Cycle":{"NtoM":["benchmark-inputs",{"PayToAddr":["faucet","done"]},2,3,64,null]}}]}]},{"WaitBenchmark":[]}]`,
	)
	want := ValueWorkloadEvidence{
		TransactionsPerSecond:  2.5,
		TransactionCount:       7,
		InputsPerTx:            2,
		OutputsPerTx:           3,
		FeeLovelace:            9,
		MinimumUTxOLovelace:    1,
		AddTxSize:              64,
		TTL:                    88,
		InitCooldownSeconds:    1.25,
		RequiredFundingOutputs: 14,
		InitialFundingOutputs:  14,
		FundingInput:           "abc#0",
		FundingLovelace:        "123",
		FundingWallet:          "funds",
		BenchmarkWallet:        "benchmark-inputs",
		DestinationWallet:      "done",
	}
	verify := func(t *testing.T, script []byte, evidence ValueWorkloadEvidence) error {
		t.Helper()
		evidence.GeneratorScriptSHA256 = fmt.Sprintf(
			"%x",
			sha256.Sum256(script),
		)
		return VerifyValueWorkloadScript(script, evidence)
	}
	require.NoError(t, verify(t, raw, want))
	for name, mutation := range map[string]string{
		"rate":     strings.Replace(string(raw), "2.5,7", "3.5,7", 1),
		"count":    strings.Replace(string(raw), "2.5,7", "2.5,8", 1),
		"fee":      strings.Replace(string(raw), `"txParamFee":9`, `"txParamFee":10`, 1),
		"padding":  strings.Replace(string(raw), `"txParamAddTxSize":64`, `"txParamAddTxSize":65`, 1),
		"ttl":      strings.Replace(string(raw), `"txParamTTL":88`, `"txParamTTL":89`, 1),
		"inputs":   strings.Replace(string(raw), `},2,3,64,null`, `},1,3,64,null`, 1),
		"outputs":  strings.Replace(string(raw), `},2,3,64,null`, `},2,4,64,null`, 1),
		"metadata": strings.Replace(string(raw), `},2,3,64,null`, `},2,3,63,null`, 1),
		"delay":    strings.Replace(string(raw), `"Delay":1.25`, `"Delay":1.5`, 1),
		"marker":   strings.Replace(string(raw), ValueWorkloadSetupCompleteMessage, "other", 1),
		"duplicate marker": strings.Replace(
			string(raw),
			`{"LogMsg":"IO value workload setup complete"}`,
			`{"LogMsg":"IO value workload setup complete"},{"LogMsg":"IO value workload setup complete"}`,
			1,
		),
		"early marker": strings.Replace(
			string(raw),
			`{"Delay":1.25},{"LogMsg":"IO value workload setup complete"}`,
			`{"LogMsg":"IO value workload setup complete"},{"Delay":1.25}`,
			1,
		),
		"late marker": strings.Replace(
			strings.Replace(
				string(raw),
				`,{"LogMsg":"IO value workload setup complete"}`,
				``,
				1,
			),
			`},{"WaitBenchmark":[]}`,
			`},{"LogMsg":"IO value workload setup complete"},{"WaitBenchmark":[]}`,
			1,
		),
		"funding input": strings.Replace(string(raw), `"abc#0"`, `"def#0"`, 1),
		"funding value": strings.Replace(string(raw), `,123,"faucet"`, `,124,"faucet"`, 1),
		"destination":   strings.Replace(string(raw), `["faucet","done"]`, `["faucet","other"]`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Error(t, verify(t, []byte(mutation), want))
		})
	}
	underfunded := []byte(
		strings.Replace(string(raw), `,123,"faucet"`, `,22,"faucet"`, 1),
	)
	underfundedEvidence := want
	underfundedEvidence.FundingLovelace = "22"
	require.ErrorContains(
		t,
		verify(t, underfunded, underfundedEvidence),
		"cannot cover",
	)
	withoutOptionalActions := []byte(
		`[{"InitWallet":"funds"},{"AddFund":["Conway","funds","abc#0",123,"faucet"]},{"InitWallet":"benchmark-inputs"},{"Submit":["Conway","LocalSocket",{"txParamFee":9,"txParamAddTxSize":0,"txParamTTL":88},{"Split":["funds",{"PayToAddr":["faucet","benchmark-inputs"]},{"PayToAddr":["faucet","funds"]},[7,7,7,7,7,7,7,7,7,7,7,7,7,7]]}]},{"LogMsg":"IO value workload setup complete"},{"InitWallet":"done"},{"Submit":["Conway",{"Benchmark":[[{"addr":"127.0.0.1","port":5101}],2.5,7]},{"txParamFee":9,"txParamAddTxSize":0,"txParamTTL":88},{"Take":[7,{"Cycle":{"NtoM":["benchmark-inputs",{"PayToAddr":["faucet","done"]},2,3,null,null]}}]}]},{"WaitBenchmark":[]}]`,
	)
	want.AddTxSize = 0
	want.InitCooldownSeconds = 0
	require.NoError(t, verify(t, withoutOptionalActions, want))
}

func TestCompileValueWorkloadSplitsMatchesReferenceCompiler(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		required uint64
		want     []ValueWorkloadSplitStep
		actual   uint64
	}{
		{
			name:     "single",
			required: 1,
			want: []ValueWorkloadSplitStep{{
				Transactions: 1, OutputsPerTx: 1, OutputLovelace: 10,
			}},
			actual: 1,
		},
		{
			name:     "below bound",
			required: 29,
			want: []ValueWorkloadSplitStep{{
				Transactions: 1, OutputsPerTx: 29, OutputLovelace: 10,
			}},
			actual: 29,
		},
		{
			name:     "at bound",
			required: 30,
			want: []ValueWorkloadSplitStep{
				{Transactions: 1, OutputsPerTx: 1, OutputLovelace: 302},
				{Transactions: 1, OutputsPerTx: 30},
			},
			actual: 30,
		},
		{
			name:     "above bound",
			required: 31,
			want: []ValueWorkloadSplitStep{
				{Transactions: 1, OutputsPerTx: 2, OutputLovelace: 302},
				{Transactions: 2, OutputsPerTx: 30},
			},
			actual: 60,
		},
		{
			name:     "multiple levels",
			required: 901,
			want: []ValueWorkloadSplitStep{
				{Transactions: 1, OutputsPerTx: 2, OutputLovelace: 9062},
				{Transactions: 2, OutputsPerTx: 30},
				{Transactions: 31, OutputsPerTx: 30},
			},
			actual: 930,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, actual, err := CompileValueWorkloadSplits(
				test.required,
				10,
				2,
			)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
			require.Equal(t, test.actual, actual)
		})
	}
	_, _, err := CompileValueWorkloadSplits(0, 10, 2)
	require.Error(t, err)
	_, _, err = CompileValueWorkloadSplits(30, ^uint64(0), 2)
	require.ErrorContains(t, err, "overflows")
}

func TestPlutusHighLevelConfigBindsPinnedProfileShapes(t *testing.T) {
	t.Parallel()
	tests := map[string]json.RawMessage{
		"LimitSaturationLoop": json.RawMessage(`{"int":1000000}`),
		"LimitTxPerBlock_8": json.RawMessage(
			`{"constructor":0,"fields":[{"int":1000000},{"list":[{"bytes":"00"}]}]}`,
		),
		"LimitTxPerBlock_4": json.RawMessage(
			`{"constructor":0,"fields":[{"int":0},{"int":1000000}]}`,
		),
	}
	for plutusType, redeemer := range tests {
		t.Run(plutusType, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			redeemerPath := filepath.Join(directory, "redeemer.json")
			require.NoError(t, os.WriteFile(redeemerPath, redeemer, 0o600))
			config := map[string]any{
				"debugMode": false, "tx_count": 900, "tps": 0.4,
				"inputs_per_tx": 1, "outputs_per_tx": 1,
				"tx_fee": 1_415_000, "min_utxo_value": 10_000_000,
				"add_tx_size": 100, "init_cooldown": 5,
				"era":                 "Conway",
				"nodeConfigFile":      "../node-0/config.json",
				"sigKey":              "../genesis/utxo-keys/utxo1/utxo.skey",
				"localNodeSocketPath": "../node-0/node.socket",
				"targetNodes": []any{
					map[string]any{
						"name": "node-0",
						"addr": "127.0.0.1",
						"port": 3001,
					},
					map[string]any{
						"name": "node-1",
						"addr": "127.0.0.1",
						"port": 3002,
					},
				},
				"submissionEndpointProtocol": nil,
				"submissionEndpointURI":      nil,
				"plutus": map[string]any{
					"type": plutusType, "script": map[string]any{"Left": "Loop"},
					"datum": nil, "redeemer": "plutus-redeemer.json",
					"limitExecutionMem": nil, "limitExecutionSteps": nil,
				},
			}
			raw, err := json.Marshal(config)
			require.NoError(t, err)
			digest := fmt.Sprintf("%x", sha256.Sum256(raw))
			evidence := PlutusWorkloadEvidence{
				SourceRevision: IOProfileSourceRevision,
				ProfileName:    "plutuscall-loop",
				SourceGeneratorPath: filepath.Join(
					directory,
					"run-script.json",
				),
				SourceGeneratorSHA256: digest,
				Workload: IOProfilePlutus{
					Type: plutusType, Script: "Loop", Redeemer: redeemer,
					TransactionsPerSecond: "2/5", TransactionCount: 900,
					InputsPerTx: 1, OutputsPerTx: 1, FeeLovelace: 1_415_000,
				},
				MinimumUTxOLovelace: 10_000_000,
				AddTxSize:           100, InitCooldownSeconds: 5,
				LocalNodeSocketPath: filepath.Join(directory, "node.socket"),
				NodeConfigFile:      filepath.Join(directory, "config.json"),
				SigningKey:          filepath.Join(directory, "utxo.skey"),
				RedeemerPath:        redeemerPath,
				ShelleyGenesisPath: filepath.Join(
					directory,
					"shelley-genesis.json",
				),
				ShelleyGenesisSHA256: strings.Repeat("b", 64),
				AlonzoGenesisPath: filepath.Join(
					directory,
					"alonzo-genesis.json",
				),
				AlonzoGenesisSHA256: strings.Repeat("c", 64),
				SetupSteps:          3,
				Budget: PlutusBudgetExpectation{
					ProtocolParametersSHA256: strings.Repeat("a", 64),
					ProtocolVersionMajor:     10,
					CostModelLanguage:        "PlutusV1",
					CostModelSHA256:          strings.Repeat("d", 64),
					BudgetPerBlock: PlutusExecutionUnits{
						Memory: 62_000_000, Steps: 20_000_000_000,
					},
					BudgetPerTx: PlutusExecutionUnits{
						Memory: 14_000_000, Steps: 10_000_000_000,
					},
					BudgetPerTxInput: PlutusExecutionUnits{
						Memory: 14_000_000, Steps: 10_000_000_000,
					},
					BudgetTarget: PlutusExecutionUnits{
						Memory: 14_000_000, Steps: 10_000_000_000,
					},
					BudgetStrategy: json.RawMessage(
						`{"tag":"TargetTxExpenditure"}`,
					),
				},
			}
			destinations := []GeneratorDestination{
				{
					Target:      "dingo",
					Endpoint:    "127.0.0.1:3001",
					ProfileName: "node-0",
				},
				{
					Target:      "reference",
					Endpoint:    "127.0.0.1:3002",
					ProfileName: "node-1",
				},
			}
			derived, err := RenderPlutusWorkloadConfig(
				raw,
				evidence,
				destinations,
			)
			require.NoError(t, err)
			evidence.GeneratorScriptSHA256 = fmt.Sprintf(
				"%x",
				sha256.Sum256(derived),
			)
			sessions, err := VerifyPlutusWorkloadConfig(
				derived,
				evidence,
				destinations,
			)
			require.NoError(t, err)
			require.EqualValues(t, 2, sessions)
			require.Contains(
				t,
				string(raw),
				`"nodeConfigFile":"../node-0/config.json"`,
			)
			require.NotContains(t, string(raw), evidence.NodeConfigFile)
			require.Contains(t, string(derived), evidence.NodeConfigFile)

			config["plutus"].(map[string]any)["type"] = "other"
			changed, err := json.Marshal(config)
			require.NoError(t, err)
			evidence.SourceGeneratorSHA256 = fmt.Sprintf(
				"%x",
				sha256.Sum256(changed),
			)
			_, err = RenderPlutusWorkloadConfig(changed, evidence, destinations)
			require.ErrorContains(t, err, "resolved semantics")
			config["plutus"].(map[string]any)["type"] = plutusType

			config["submissionEndpointURI"] = "ws://127.0.0.1:1337"
			changed, err = json.Marshal(config)
			require.NoError(t, err)
			evidence.SourceGeneratorSHA256 = fmt.Sprintf(
				"%x",
				sha256.Sum256(changed),
			)
			_, err = RenderPlutusWorkloadConfig(changed, evidence, destinations)
			require.ErrorContains(t, err, "unsupported high-level option")
		})
	}
}

func TestPlutusSetupBoundaryUsesFinalPinnedSplit(t *testing.T) {
	t.Parallel()
	steps, err := PlutusWorkloadSetupSteps(900, 1)
	require.NoError(t, err)
	require.EqualValues(t, 3, steps)

	var capture GeneratorCapture
	require.NoError(t, capture.configureSetup(
		PlutusWorkloadSetupCompleteMessage,
		steps,
	))
	for i := uint64(1); i < steps; i++ {
		event, err := capture.Observe(generatorDebugTrace(
			t,
			PlutusWorkloadSetupCompleteMessage,
		))
		require.NoError(t, err)
		require.Nil(t, event)
	}
	event, err := capture.Observe(generatorDebugTrace(
		t,
		PlutusWorkloadSetupCompleteMessage,
	))
	require.NoError(t, err)
	require.NotNil(t, event)
}

func TestValueWorkloadMinimumInputMatchesReferenceCompiler(t *testing.T) {
	t.Parallel()
	got, err := ValueWorkloadMinimumInput(2, 3, 1, 9)
	require.NoError(t, err)
	require.EqualValues(t, 7, got)

	got, err = ValueWorkloadMinimumInput(2, 2, 10_000_000, 1_000_000)
	require.NoError(t, err)
	require.EqualValues(t, 10_500_001, got)

	_, err = ValueWorkloadMinimumInput(0, 1, 1, 1)
	require.ErrorContains(t, err, "positive")
	_, err = ValueWorkloadMinimumInput(1, 2, ^uint64(0), 1)
	require.ErrorContains(t, err, "overflows")
}

func TestReferenceGeneratorReconcilesActiveHooksAcrossThreads(t *testing.T) {
	t.Parallel()
	a, b, c, d := fmt.Sprintf(
		"%064x",
		1,
	), fmt.Sprintf(
		"%064x",
		2,
	), fmt.Sprintf(
		"%064x",
		3,
	), fmt.Sprintf(
		"%064x",
		4,
	)
	var capture GeneratorCapture
	feed := func(kind, thread string, ids []string) *GeneratorEvent {
		e, err := capture.Observe(generatorTrace(t, kind, thread, ids, nil))
		require.NoError(t, err)
		return e
	}
	feed("SubmissionClientReplyTxIds", "worker-a", []string{a, b})
	feed("SubmissionClientReplyTxIds", "worker-b", []string{c, d})
	feed("SubmissionClientUnAcked", "worker-a", []string{a, b})
	feed("SubmissionClientUnAcked", "worker-b", []string{c})
	pulledA := feed("TraceBenchTxSubServReq", "worker-a", []string{a, b})
	pulledB := feed("TraceBenchTxSubServReq", "worker-b", []string{c, d})
	require.Equal(t, []string{a, b}, pulledA.Prepared)
	require.Equal(
		t,
		[]string{c},
		pulledB.Prepared,
		"requested unavailable IDs must not become prepared replies",
	)
	feed("TraceBenchTxSubServUnav", "worker-b", []string{d})
	summary := map[string]any{
		"ssTxSent":        3,
		"ssTxUnavailable": 1,
		"ssElapsed":       2.1,
		"ssThreadwiseTps": []float64{1.0, 0.5},
		"ssFailures":      []string{},
	}
	e, err := capture.Observe(
		generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, summary),
	)
	require.NoError(t, err)
	require.NoError(t, capture.Verify(4, 4, 1, 2))
	require.ErrorContains(
		t,
		capture.Verify(4, 4, 1, 1),
		"session population",
	)
	e.Summary.Sent = 9999
	require.NoError(
		t,
		capture.Verify(4, 4, 1, 2),
		"consumer-owned events cannot mutate authoritative source accounting",
	)
	_, err = capture.Observe(
		generatorTrace(
			t,
			"SubmissionClientReplyTxIds",
			"worker-a",
			[]string{a},
			nil,
		),
	)
	require.ErrorContains(t, err, "after its summary")
}

func TestReferenceGeneratorInterruptedCompletionPinsCapturedPrefix(
	t *testing.T,
) {
	t.Parallel()
	a, b, c, d := fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 2),
		fmt.Sprintf("%064x", 3), fmt.Sprintf("%064x", 4)
	capture := interruptedGeneratorCapture(t, a, b, c, d, true)
	completion, err := capture.interruptedCompletion(4, 2, false)
	require.NoError(t, err)
	require.Equal(t, GeneratorCompletion{
		Interrupted: true,
		OfferIDs:    []string{a, b, c, d},
		Pulls:       4,
		Prepared:    3,
		Unavailable: 1,
	}, completion)
	completion.OfferIDs[0] = d
	again, err := capture.interruptedCompletion(4, 2, false)
	require.NoError(t, err)
	require.Equal(t, []string{a, b, c, d}, again.OfferIDs)

	_, err = capture.interruptedCompletion(3, 2, false)
	require.ErrorContains(t, err, "bounded offer/pull/prepared population")
	_, err = capture.interruptedCompletion(4, 1, false)
	require.ErrorContains(t, err, "session population")
	_, err = capture.interruptedCompletion(4, 2, true)
	require.ErrorContains(t, err, "omitted its Plutus calibration")
}

func TestReferenceGeneratorInterruptedCompletionFailsClosed(t *testing.T) {
	t.Parallel()
	a, b, c, d := fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 2),
		fmt.Sprintf("%064x", 3), fmt.Sprintf("%064x", 4)

	empty := &GeneratorCapture{}
	_, err := empty.interruptedCompletion(4, 2, false)
	require.ErrorContains(t, err, "positive bounded")

	unfinished := interruptedGeneratorCapture(t, a, b, c, d, false)
	_, err = unfinished.interruptedCompletion(4, 2, false)
	require.ErrorContains(t, err, "unavailable-ID trace tail")

	zeroPrepared := &GeneratorCapture{}
	for _, record := range [][]byte{
		generatorTrace(t, "SubmissionClientReplyTxIds", "worker", []string{a}, nil),
		generatorTrace(t, "SubmissionClientUnAcked", "worker", []string{}, nil),
		generatorTrace(t, "TraceBenchTxSubServReq", "worker", []string{a}, nil),
		generatorTrace(t, "TraceBenchTxSubServUnav", "worker", []string{a}, nil),
	} {
		_, err = zeroPrepared.Observe(record)
		require.NoError(t, err)
	}
	_, err = zeroPrepared.interruptedCompletion(1, 1, false)
	require.ErrorContains(t, err, "positive bounded")

	completed := interruptedGeneratorCapture(t, a, b, c, d, true)
	_, err = completed.Observe(generatorTrace(
		t,
		"TraceBenchTxSubSummary",
		"control",
		nil,
		map[string]any{
			"ssTxSent": 3, "ssTxUnavailable": 1, "ssElapsed": 1,
			"ssThreadwiseTps": []float64{1, 1}, "ssFailures": []string{},
		},
	))
	require.NoError(t, err)
	_, err = completed.interruptedCompletion(4, 2, false)
	require.ErrorContains(t, err, "completed summary")

	corrupt := &GeneratorCapture{}
	_, err = corrupt.Observe(generatorTrace(
		t,
		"SubmissionClientReplyTxIds",
		"worker",
		[]string{"not-a-hash"},
		nil,
	))
	require.Error(t, err)
	_, err = corrupt.interruptedCompletion(1, 1, false)
	require.Error(t, err)
}

func TestReferenceGeneratorInterruptClassifiesOnlyItsOwnedStop(t *testing.T) {
	id := fmt.Sprintf("%064x", 1)
	start := func(t *testing.T) (*ReferenceGenerator, context.Context) {
		t.Helper()
		directory := t.TempDir()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		t.Cleanup(cancel)
		process, err := StartCommand(
			ctx,
			fixtureSpec(t),
			directory,
			NewJournal(io.Discard),
			nil,
		)
		require.NoError(t, err)
		t.Cleanup(func() {
			stop, cancel := context.WithTimeout(
				context.WithoutCancel(t.Context()),
				5*time.Second,
			)
			defer cancel()
			_ = process.Stop(stop)
		})
		return &ReferenceGenerator{
			Process: process,
			plan: GeneratorPlan{
				Process:        process.Spec,
				DeclaredOffers: 1,
				MinimumPulls:   1,
			},
			sessions: 1,
			capture: GeneratorCapture{
				offers:          map[string]uint64{id: 1},
				pulls:           1,
				pullIDs:         map[string]uint64{id: 1},
				prepared:        1,
				expectedMissing: map[string][]string{},
				sessionThreads:  map[string]bool{"worker": true},
			},
			done: make(chan struct{}),
		}, ctx
	}

	owned, ownedCtx := start(t)
	windowEnd := time.Now().Add(5 * time.Second)
	type finishResult struct {
		completion GeneratorCompletion
		err        error
	}
	finished := make(chan finishResult, 1)
	go func() {
		completion, err := owned.Finish(ownedCtx, windowEnd)
		finished <- finishResult{completion: completion, err: err}
	}()
	stop, cancelStop := context.WithTimeout(
		context.WithoutCancel(t.Context()),
		5*time.Second,
	)
	require.NoError(t, owned.Interrupt(stop, time.Now()))
	cancelStop()
	result := <-finished
	require.NoError(t, result.err)
	require.True(t, result.completion.Interrupted)
	require.Equal(t, []string{id}, result.completion.OfferIDs)
	require.True(t, owned.Process.OwnerStopInitiated())

	completed, completedCtx := start(t)
	completed.capture.summary = &GeneratorSummary{
		Sent:          1,
		Unavailable:   0,
		Elapsed:       1,
		ThreadwiseTPS: []float64{1},
		Failures:      []string{},
	}
	completed.capture.summaryAt = time.Now().Add(-time.Second)
	completedEnd := time.Now().Add(5 * time.Second)
	completedFinished := make(chan finishResult, 1)
	go func() {
		completion, err := completed.Finish(completedCtx, completedEnd)
		completedFinished <- finishResult{completion: completion, err: err}
	}()
	completedStop, cancelCompletedStop := context.WithTimeout(
		context.WithoutCancel(t.Context()),
		5*time.Second,
	)
	require.NoError(t, completed.Interrupt(completedStop, time.Now()))
	cancelCompletedStop()
	completedResult := <-completedFinished
	require.NoError(t, completedResult.err)
	require.False(t, completedResult.completion.Interrupted)
	require.Equal(t, []string{id}, completedResult.completion.OfferIDs)
	require.True(t, completed.Process.OwnerStopInitiated())

	late, lateCtx := start(t)
	late.capture.summary = &GeneratorSummary{
		Sent:          1,
		Unavailable:   0,
		Elapsed:       1,
		ThreadwiseTPS: []float64{1},
		Failures:      []string{},
	}
	late.capture.summaryAt = time.Now().Add(time.Minute)
	lateEnd := time.Now().Add(5 * time.Second)
	lateFinished := make(chan finishResult, 1)
	go func() {
		completion, err := late.Finish(lateCtx, lateEnd)
		lateFinished <- finishResult{completion: completion, err: err}
	}()
	lateStop, cancelLateStop := context.WithTimeout(
		context.WithoutCancel(t.Context()),
		5*time.Second,
	)
	require.NoError(t, late.Interrupt(lateStop, time.Now()))
	cancelLateStop()
	lateResult := <-lateFinished
	require.ErrorContains(t, lateResult.err, "completed summary")
	require.True(t, late.Process.OwnerStopInitiated())

	direct, directCtx := start(t)
	directEnd := time.Now().Add(5 * time.Second)
	directFinished := make(chan finishResult, 1)
	go func() {
		completion, err := direct.Finish(directCtx, directEnd)
		directFinished <- finishResult{completion: completion, err: err}
	}()
	directStop, cancelDirectStop := context.WithTimeout(
		context.WithoutCancel(t.Context()),
		5*time.Second,
	)
	require.NoError(t, direct.Process.Stop(directStop))
	cancelDirectStop()
	directResult := <-directFinished
	require.Error(t, directResult.err)
	require.False(t, directResult.completion.Interrupted)
}

func interruptedGeneratorCapture(
	t *testing.T,
	a, b, c, d string,
	finishUnavailable bool,
) *GeneratorCapture {
	t.Helper()
	capture := &GeneratorCapture{}
	records := [][]byte{
		generatorTrace(t, "SubmissionClientReplyTxIds", "worker-a", []string{b, a}, nil),
		generatorTrace(t, "SubmissionClientReplyTxIds", "worker-b", []string{d, c}, nil),
		generatorTrace(t, "SubmissionClientUnAcked", "worker-a", []string{a, b}, nil),
		generatorTrace(t, "SubmissionClientUnAcked", "worker-b", []string{c}, nil),
		generatorTrace(t, "TraceBenchTxSubServReq", "worker-a", []string{a, b}, nil),
		generatorTrace(t, "TraceBenchTxSubServReq", "worker-b", []string{c, d}, nil),
	}
	if finishUnavailable {
		records = append(records, generatorTrace(
			t,
			"TraceBenchTxSubServUnav",
			"worker-b",
			[]string{d},
			nil,
		))
	}
	for _, record := range records {
		_, err := capture.Observe(record)
		require.NoError(t, err)
	}
	return capture
}

func TestReferenceGeneratorCapturesOnlyUniqueSetupBoundary(t *testing.T) {
	t.Parallel()
	var capture GeneratorCapture
	event, err := capture.Observe(generatorDebugTrace(t, "ordinary debug"))
	require.NoError(t, err)
	require.Nil(t, event)
	event, err = capture.Observe(generatorDebugTrace(
		t,
		ValueWorkloadSetupCompleteMessage,
	))
	require.NoError(t, err)
	require.Equal(t, "TraceBenchTxSubDebug", event.Kind)
	require.Empty(t, event.IDs)
	_, err = capture.Observe(generatorDebugTrace(
		t,
		ValueWorkloadSetupCompleteMessage,
	))
	require.ErrorContains(t, err, "duplicate setup-complete")

	id := fmt.Sprintf("%064x", 1)
	var late GeneratorCapture
	_, err = late.Observe(generatorTrace(
		t,
		"SubmissionClientReplyTxIds",
		"worker",
		[]string{id},
		nil,
	))
	require.NoError(t, err)
	_, err = late.Observe(generatorDebugTrace(
		t,
		ValueWorkloadSetupCompleteMessage,
	))
	require.ErrorContains(t, err, "after benchmark offers")
}

func TestReferenceGeneratorSetupBoundaryMustPrecedeSystemStart(t *testing.T) {
	t.Parallel()
	start := time.Now().Add(time.Second)
	g := &ReferenceGenerator{
		setup: make(chan GeneratorEvent, 1),
		done:  make(chan struct{}),
	}
	g.setup <- GeneratorEvent{
		At: start.Add(-time.Second), ObservedAt: start.Add(-time.Nanosecond),
	}
	_, err := g.WaitSetup(context.Background(), start)
	require.NoError(t, err)

	late := &ReferenceGenerator{
		setup: make(chan GeneratorEvent, 1),
		done:  make(chan struct{}),
	}
	late.setup <- GeneratorEvent{At: start, ObservedAt: start.Add(-time.Second)}
	_, err = late.WaitSetup(context.Background(), start)
	require.ErrorContains(t, err, "at or after system start")
	lateReceipt := &ReferenceGenerator{
		setup: make(chan GeneratorEvent, 1),
		done:  make(chan struct{}),
	}
	lateReceipt.setup <- GeneratorEvent{
		At: start.Add(-time.Second), ObservedAt: start,
	}
	_, err = lateReceipt.WaitSetup(context.Background(), start)
	require.ErrorContains(t, err, "at or after system start")

	missing := &ReferenceGenerator{
		setup: make(chan GeneratorEvent, 1),
		done:  make(chan struct{}),
	}
	close(missing.done)
	_, err = missing.WaitSetup(context.Background(), start)
	require.ErrorContains(t, err, "without a setup-complete marker")

	waiting := &ReferenceGenerator{
		setup: make(chan GeneratorEvent, 1),
		done:  make(chan struct{}),
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = waiting.WaitSetup(canceled, start)
	require.ErrorIs(t, err, context.Canceled)
}

func TestReferenceGeneratorAcceptsOneDeclaredSession(t *testing.T) {
	t.Parallel()
	id := fmt.Sprintf("%064x", 1)
	var capture GeneratorCapture
	for _, record := range [][]byte{
		generatorTrace(
			t,
			"SubmissionClientReplyTxIds",
			"worker",
			[]string{id},
			nil,
		),
		generatorTrace(
			t,
			"SubmissionClientUnAcked",
			"worker",
			[]string{id},
			nil,
		),
		generatorTrace(
			t,
			"TraceBenchTxSubServReq",
			"worker",
			[]string{id},
			nil,
		),
		generatorTrace(
			t,
			"TraceBenchTxSubSummary",
			"control",
			nil,
			map[string]any{
				"ssTxSent":        1,
				"ssTxUnavailable": 0,
				"ssElapsed":       1,
				"ssThreadwiseTps": []float64{1},
				"ssFailures":      []string{},
			},
		),
	} {
		_, err := capture.Observe(record)
		require.NoError(t, err)
	}
	require.NoError(t, capture.Verify(1, 1, 0, 1))
}

func TestReferenceGeneratorRequiresDeclaredPlutusCalibration(t *testing.T) {
	t.Parallel()
	id := fmt.Sprintf("%064x", 1)
	var capture GeneratorCapture
	event, err := capture.Observe(generatorTrace(
		t,
		"TraceBenchPlutusBudgetSummary",
		"control",
		nil,
		plutusBudgetFixture(),
	))
	require.NoError(t, err)
	require.Equal(t, "fallback: Loop.plutus", event.PlutusBudget.ScriptID)
	for _, record := range [][]byte{
		generatorTrace(t, "SubmissionClientReplyTxIds", "worker", []string{id}, nil),
		generatorTrace(t, "SubmissionClientUnAcked", "worker", []string{id}, nil),
		generatorTrace(t, "TraceBenchTxSubServReq", "worker", []string{id}, nil),
		generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{
			"ssTxSent": 1, "ssTxUnavailable": 0, "ssElapsed": 1,
			"ssThreadwiseTps": []float64{1}, "ssFailures": []string{},
		}),
	} {
		_, err = capture.Observe(record)
		require.NoError(t, err)
	}
	expected := decodedPlutusBudgetFixture(t)
	require.NoError(t, capture.VerifyPlutus(1, 1, 0, 1, &expected))
	different := expected.clone()
	*different.ProjectedTxFee++
	require.ErrorContains(
		t,
		capture.VerifyPlutus(1, 1, 0, 1, &different),
		"differs from the declared calibration",
	)

	var duplicate GeneratorCapture
	_, err = duplicate.Observe(generatorTrace(
		t,
		"TraceBenchPlutusBudgetSummary",
		"control",
		nil,
		plutusBudgetFixture(),
	))
	require.NoError(t, err)
	_, err = duplicate.Observe(generatorTrace(
		t,
		"TraceBenchPlutusBudgetSummary",
		"control",
		nil,
		plutusBudgetFixture(),
	))
	require.ErrorContains(t, err, "duplicate Plutus budget")
}

func TestPlutusBudgetSummaryRejectsInvalidProjection(t *testing.T) {
	t.Parallel()
	invalid := plutusBudgetFixture()
	invalid["projectedBudgetUnusedPerBlock"].(map[string]any)["memory"] = 6_002_095
	_, err := (&GeneratorCapture{}).Observe(generatorTrace(
		t, "TraceBenchPlutusBudgetSummary", "control", nil, invalid,
	))
	require.ErrorContains(t, err, "does not reconcile")

	missing := plutusBudgetFixture()
	delete(missing, "projectedTxFee")
	_, err = (&GeneratorCapture{}).Observe(generatorTrace(
		t, "TraceBenchPlutusBudgetSummary", "control", nil, missing,
	))
	require.ErrorContains(t, err, "schema differs")
}

func TestReferenceGeneratorMissingOrContradictoryEvidenceFails(t *testing.T) {
	t.Parallel()
	id := fmt.Sprintf("%064x", 1)
	for name, records := range map[string][][]byte{
		"announcement_on_different_session": {
			generatorTrace(t, "SubmissionClientReplyTxIds", "worker-a", []string{id}, nil),
			generatorTrace(t, "SubmissionClientUnAcked", "worker-b", []string{id}, nil),
			generatorTrace(t, "TraceBenchTxSubServReq", "worker-b", []string{id}, nil),
		},
		"normal_detail_omits_ids":    {generatorTrace(t, "SubmissionClientReplyTxIds", "worker", nil, nil)},
		"body_pull_without_snapshot": {generatorTrace(t, "TraceBenchTxSubServReq", "worker", []string{id}, nil)},
		"truncated_hash":             {generatorTrace(t, "SubmissionClientReplyTxIds", "worker", []string{"1234"}, nil)},
		"failed_workers":             {generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{"ssTxSent": 1, "ssTxUnavailable": 0, "ssElapsed": 1, "ssThreadwiseTps": []float64{1}, "ssFailures": []string{"worker failed"}})},
		"omitted_zero_counter":       {generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{"ssTxSent": 1, "ssElapsed": 1, "ssThreadwiseTps": []float64{1}, "ssFailures": []string{}})},
		"missing_session_rates":      {generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{"ssTxSent": 1, "ssTxUnavailable": 0, "ssElapsed": 1, "ssFailures": []string{}})},
		"negative_session_rate":      {generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{"ssTxSent": 1, "ssTxUnavailable": 0, "ssElapsed": 1, "ssThreadwiseTps": []float64{-1}, "ssFailures": []string{}})},
		"negative_interval":          {generatorTrace(t, "TraceBenchTxSubSummary", "control", nil, map[string]any{"ssTxSent": 1, "ssTxUnavailable": 0, "ssElapsed": -1, "ssThreadwiseTps": []float64{1}, "ssFailures": []string{}})},
	} {
		t.Run(name, func(t *testing.T) {
			var c GeneratorCapture
			var err error
			for _, r := range records {
				_, err = c.Observe(r)
				if err != nil {
					break
				}
			}
			require.Error(t, err)
			require.Error(t, c.Verify(1, 1, 0, 1))
		})
	}
	var empty GeneratorCapture
	require.Error(
		t,
		empty.Verify(1, 1, 0, 1),
		"a clean exit with no real workload cannot establish successful setup",
	)
	var inactive GeneratorCapture
	_, err := inactive.Observe(
		generatorTrace(t, "TraceBenchTxSubStart", "worker", []string{id}, nil),
	)
	require.NoError(t, err)
	require.Error(
		t,
		inactive.Verify(1, 1, 0, 1),
		"inactive stages cannot replace active announcements",
	)
}
