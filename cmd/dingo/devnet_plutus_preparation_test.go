//go:build linux && devnet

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
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

func TestPrepareLiveDevnetExecutesPinnedPlutusProfile(t *testing.T) {
	plan := livePlutusPreparationPlan(t)
	profile := plan.IOProfile
	source := profile.Inputs["generator"]
	sourceRaw, err := os.ReadFile(source.Path)
	require.NoError(t, err)

	trial, err := prepareLiveDevnet(context.Background(), plan)
	require.NoError(t, err)
	defer releasePreparedTracerLease(t, trial)
	require.NoError(t, trial.Validate())

	unchanged, err := os.ReadFile(source.Path)
	require.NoError(t, err)
	require.Equal(t, sourceRaw, unchanged)
	require.NotNil(t, trial.Generator)
	require.NotNil(t, trial.Generator.PlutusWorkload)
	require.Nil(t, trial.Generator.ValueWorkload)
	require.GreaterOrEqual(t, len(trial.Generator.Process.Arguments), 2)
	require.Equal(t, "json_highlevel", trial.Generator.Process.Arguments[0])
	derivedPath := trial.Generator.Process.Arguments[1]
	require.NotEqual(t, source.Path, derivedPath)
	require.Equal(
		t,
		trial.Generator.PlutusWorkload.GeneratorScriptSHA256,
		trial.Generator.Process.InputFiles[derivedPath],
	)
	require.Equal(
		t,
		source.SHA256,
		trial.Generator.Process.InputFiles[source.Path],
	)

	protocol, err := experiment.ResolveIOProfilePlutusProtocol(*profile)
	require.NoError(t, err)
	evidence := trial.Generator.PlutusWorkload
	require.NoError(t, experiment.ValidatePlutusProtocolGenesis(
		evidence.ShelleyGenesisPath,
		evidence.AlonzoGenesisPath,
		protocol,
	))
	generated := map[string]string{
		evidence.ShelleyGenesisPath: evidence.ShelleyGenesisSHA256,
		evidence.AlonzoGenesisPath:  evidence.AlonzoGenesisSHA256,
	}
	external := profileArtifactDigests(profile)
	for path, digest := range generated {
		require.Equal(t, digest, trial.Generator.Process.InputFiles[path])
	}
	for path, digest := range external {
		require.Equal(t, digest, trial.Generator.Process.InputFiles[path])
	}
	for _, node := range trial.Nodes {
		for path, digest := range external {
			require.Equal(t, digest, node.Process.InputFiles[path])
		}
		for path, digest := range generated {
			require.Equal(t, digest, node.Process.InputFiles[path])
		}
	}

	require.NotNil(t, trial.ReferenceTracer)
	require.Contains(t, trial.ReferenceTracer.ExpectedLogDirectories, "TxGenerator")
	require.Equal(t, external, trial.ReferenceTracer.ProfileInputs)
	for path, digest := range external {
		require.Equal(t, digest, trial.ReferenceTracer.Process.InputFiles[path])
	}
}

func TestPrepareLiveDevnetBindsBlockTargetGeneratorCohort(t *testing.T) {
	plan := livePlutusPreparationPlan(t)
	block := uint64(1)
	plan.IOProfile.Lifecycle.ShutdownOnBlockSynced = &block

	resolvedInput := plan.IOProfile.Inputs["resolved-profile"]
	resolvedRaw, err := os.ReadFile(resolvedInput.Path)
	require.NoError(t, err)
	var resolved map[string]any
	require.NoError(t, json.Unmarshal(resolvedRaw, &resolved))
	resolved["node"].(map[string]any)["shutdown_on_block_synced"] = block
	resolvedRaw, err = json.Marshal(resolved)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(resolvedInput.Path, resolvedRaw, 0o600))
	resolvedInput.SHA256, err = experiment.FileSHA256(resolvedInput.Path)
	require.NoError(t, err)
	plan.IOProfile.Inputs["resolved-profile"] = resolvedInput

	trial, err := prepareLiveDevnet(context.Background(), plan)
	require.NoError(t, err)
	defer releasePreparedTracerLease(t, trial)
	require.NoError(t, trial.Validate())
	require.NotNil(t, trial.Termination)
	require.Equal(t, block, *trial.Termination.BlockSynced)
	require.NotNil(t, trial.GeneratorPrelaunch)
	require.NotNil(t, trial.GeneratedGenesisBaseline)
	require.NotNil(t, trial.Generator)
	for _, node := range trial.Nodes {
		if !node.Eligible {
			continue
		}
		require.NotNil(t, node.Outcomes)
		require.Equal(
			t,
			devnet.OutcomeExpectation{
				Population: devnet.OutcomePopulationActualGeneratorOffers,
			},
			*node.Outcomes,
		)
	}
}

func profileArtifactDigests(
	profile *experiment.IOProfileResolution,
) map[string]string {
	result := make(map[string]string)
	for _, input := range profile.Inputs {
		if input.Disposition == "artifact" {
			result[input.Path] = input.SHA256
		}
	}
	return result
}

func livePlutusPreparationPlan(t *testing.T) liveDevnetBenchmark {
	t.Helper()
	test := liveIdlePreparationCase{
		name: "idle", slotDurationNS: int64(time.Second), epochLength: 600,
		activeSlotsCoefficient: "1/20", securityParameter: 3,
		futureOffsetNS: 40_000_000_000, measurementNS: 600_000_000_000,
		snapshotIntervalSlots: 4230,
	}
	plan := liveIdlePreparationPlan(t, test)
	plan.Generator = plan.Reference
	plan.GeneratorTarget = "reference"
	profile := plan.IOProfile
	profile.Name = "plutuscall-voltv11-ripemd"
	profile.Family = "profilesPlutuscall"
	profile.Scenario = "fixed-loaded"
	profile.MeasurementNS = test.measurementNS
	profile.Generator = experiment.IOProfileGenerator{
		TransactionsPerSecond: "2/5", TransactionCount: 240,
		InputsPerTx: 1, OutputsPerTx: 1, FeeLovelace: 1_415_000,
		MinimumUTxOLovelace: 10_000_000, AddTxSize: 100, TTL: 1_000_000,
	}
	profile.Plutus = &experiment.IOProfilePlutus{
		Type: "LimitTxPerBlock_4", Script: "Ripemd160",
		Redeemer:              json.RawMessage(`{"int":1000000}`),
		TransactionsPerSecond: "2/5", TransactionCount: 240,
		InputsPerTx: 1, OutputsPerTx: 1, FeeLovelace: 1_415_000,
	}
	profile.Lifecycle = experiment.IOProfileLifecycle{
		GeneratorEpochs: 3, GeneratorDurationNS: test.measurementNS,
		InitCooldownNS: int64(5 * time.Second),
	}

	root := filepath.Dir(profile.Inputs["resolved-profile"].Path)
	writeInput := func(name string, value any) experiment.IOProfileInput {
		t.Helper()
		raw, err := json.Marshal(value)
		require.NoError(t, err)
		path := filepath.Join(root, name)
		require.NoError(t, os.WriteFile(path, append(raw, '\n'), 0o600))
		digest, err := experiment.FileSHA256(path)
		require.NoError(t, err)
		return experiment.IOProfileInput{
			Disposition: "artifact", Path: path, SHA256: digest,
		}
	}

	model := make([]int64, 350)
	for i := range model {
		model[i] = int64(i + 1)
	}
	block := map[string]uint64{
		"memory": 72_000_000, "steps": 20_000_000_000,
	}
	transaction := map[string]uint64{
		"memory": 16_500_000, "steps": 10_000_000_000,
	}
	protocolModels := map[string][]int64{"PlutusV3": model}
	profile.Inputs["protocol-parameters"] = writeInput(
		"protocol-parameters.json",
		map[string]any{
			"protocolVersion":        map[string]uint64{"major": 11, "minor": 0},
			"costModels":             protocolModels,
			"maxBlockExecutionUnits": block,
			"maxTxExecutionUnits":    transaction,
		},
	)
	redeemer := map[string]any{"int": 1_000_000}
	profile.Inputs["plutus-redeemer"] = writeInput(
		"plutus-redeemer.json",
		redeemer,
	)
	targets := make([]map[string]any, 6)
	for i := range targets {
		targets[i] = map[string]any{
			"name": "node-" + strconv.Itoa(i),
			"addr": "127.0.0.1", "port": 3001 + i,
		}
	}
	profile.Inputs["generator"] = writeInput("run-script.json", map[string]any{
		"debugMode": false, "tx_count": 240, "tps": 0.4,
		"inputs_per_tx": 1, "outputs_per_tx": 1,
		"tx_fee": 1_415_000, "min_utxo_value": 10_000_000,
		"add_tx_size": 100, "init_cooldown": 5, "era": "Conway",
		"nodeConfigFile":             "../node-0/config.json",
		"sigKey":                     "../genesis/utxo-keys/utxo1/utxo.skey",
		"localNodeSocketPath":        "../node-0/node.socket",
		"targetNodes":                targets,
		"submissionEndpointProtocol": nil,
		"submissionEndpointURI":      nil,
		"plutus": map[string]any{
			"type":   "LimitTxPerBlock_4",
			"script": map[string]string{"Left": "Ripemd160"},
			"datum":  nil, "redeemer": "plutus-redeemer.json",
			"limitExecutionMem": nil, "limitExecutionSteps": nil,
		},
	})

	resolvedPath := profile.Inputs["resolved-profile"].Path
	resolvedRaw, err := os.ReadFile(resolvedPath)
	require.NoError(t, err)
	var resolved map[string]any
	require.NoError(t, json.Unmarshal(resolvedRaw, &resolved))
	resolved["name"] = profile.Name
	resolved["scenario"] = profile.Scenario
	genesis := resolved["genesis"].(map[string]any)
	genesis["shelley"] = map[string]any{
		"protocolParams": map[string]any{
			"protocolVersion": map[string]uint64{"major": 11, "minor": 0},
		},
	}
	genesis["alonzo"] = map[string]any{
		"maxBlockExUnits": map[string]uint64{
			"exUnitsMem": block["memory"], "exUnitsSteps": block["steps"],
		},
		"maxTxExUnits": map[string]uint64{
			"exUnitsMem":   transaction["memory"],
			"exUnitsSteps": transaction["steps"],
		},
		"costModels":  map[string]any{},
		"extraConfig": map[string]any{"costModels": protocolModels},
	}
	genesis["conway"] = map[string]any{"plutusV3CostModel": model[:251]}
	generator := resolved["generator"].(map[string]any)
	generator["tps"] = 0.4
	generator["inputs_per_tx"] = 1
	generator["outputs_per_tx"] = 1
	generator["tx_fee"] = 1_415_000
	generator["tx_count"] = 240
	generator["plutus"] = map[string]any{
		"type": "LimitTxPerBlock_4", "script": "Ripemd160",
		"redeemer": redeemer,
	}
	profile.Inputs["resolved-profile"] = writeInput(
		"resolved-profile.json",
		resolved,
	)

	template := filepath.Join(
		filepath.Dir(plan.CLI.Path),
		"cardano-template",
		"shelley-genesis.json",
	)
	templateRaw, err := os.ReadFile(template)
	require.NoError(t, err)
	var templateGenesis map[string]any
	require.NoError(t, json.Unmarshal(templateRaw, &templateGenesis))
	protocolParams := templateGenesis["protocolParams"].(map[string]any)
	protocolParams["protocolVersion"] = map[string]uint64{
		"major": 11, "minor": 0,
	}
	templateRaw, err = json.MarshalIndent(templateGenesis, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(template, append(templateRaw, '\n'), 0o600))
	generatedGenesis, err := shelley.NewShelleyGenesisFromFile(template)
	require.NoError(t, err)
	utxos, err := generatedGenesis.GenesisUtxos()
	require.NoError(t, err)
	require.NotEmpty(t, utxos)
	executableRaw, err := os.ReadFile(plan.CLI.Path)
	require.NoError(t, err)
	executableRaw = []byte(strings.ReplaceAll(
		string(executableRaw),
		"60"+strings.Repeat("01", 28),
		utxos[0].Output.Address().String(),
	))
	require.NoError(t, os.WriteFile(plan.CLI.Path, executableRaw, 0o700))
	binaryDigest, err := experiment.FileSHA256(plan.CLI.Path)
	require.NoError(t, err)
	binary := liveBenchmarkBinary{Path: plan.CLI.Path, SHA256: binaryDigest}
	plan.Reference = binary
	plan.CLI = binary
	plan.Generator = binary
	plan.Tracer = binary
	return plan
}
