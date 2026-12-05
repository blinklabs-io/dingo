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

package devnet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestNetworkExperimentAcceptsDeclaredMeasuredTopologies(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		nodes []ExperimentNode
	}{
		{
			name: "solo Dingo with independent verifier",
			nodes: []ExperimentNode{
				topologyExperimentNode("dingo", 5101, true, true),
				topologyExperimentNode("verifier", 5102, false, false),
			},
		},
		{
			name: "solo reference",
			nodes: []ExperimentNode{
				topologyExperimentNode("reference", 5101, false, true),
			},
		},
		{
			name: "homogeneous Dingo cluster with independent verifier",
			nodes: []ExperimentNode{
				topologyExperimentNode("dingo-1", 5101, true, true),
				topologyExperimentNode("dingo-2", 5102, true, true),
				topologyExperimentNode("verifier", 5103, false, false),
			},
		},
		{
			name: "homogeneous reference cluster",
			nodes: []ExperimentNode{
				topologyExperimentNode("reference-1", 5101, false, true),
				topologyExperimentNode("reference-2", 5102, false, true),
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			plan := topologyExperiment(test.nodes...)
			require.NoError(
				t,
				plan.Validate(),
				"declared measured topology must be accepted",
			)
		})
	}
}

func TestNetworkExperimentRejectsChainSyncBeforeGenericNodeErrors(
	t *testing.T,
) {
	t.Parallel()
	plan := topologyExperiment(
		topologyExperimentNode("fetcher", 5101, true, true),
		topologyExperimentNode("server", 5102, false, false),
	)
	plan.IOProfile = &experiment.IOProfileResolution{Scenario: "chainsync"}
	plan.Nodes[0].Endpoint.Role = "fetcher"
	plan.Nodes[0].StatePolicy = "prepared"
	require.EqualError(
		t,
		plan.Validate(),
		"IO ChainSync execution is unavailable: "+
			experiment.IOProfileChainSyncExecutionBlocker,
	)
}

func TestNetworkExperimentNamesTracerChainSyncBlocker(t *testing.T) {
	t.Parallel()
	plan := topologyExperiment(
		topologyExperimentNode("fetcher", 5101, true, true),
		topologyExperimentNode("server", 5102, false, false),
	)
	plan.IOProfile = &experiment.IOProfileResolution{
		Name:     "chainsync-early-byron",
		Scenario: "chainsync",
	}
	require.EqualError(
		t,
		plan.Validate(),
		"IO ChainSync execution is unavailable: "+
			experiment.IOProfileChainSyncTracerExecutionBlocker,
	)
}

func TestNetworkExperimentValidatesSelectedChainTermination(t *testing.T) {
	t.Parallel()
	target := uint64(12)
	plan := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("reference", 5102, false, true),
	)
	plan.Termination = &experiment.ChainTermination{BlockSynced: &target}
	require.ErrorContains(t, plan.Validate(), "requires a resolved IO profile")

	plan.Actions = []NetworkAction{{Kind: "restart", Node: "dingo"}}
	require.ErrorContains(
		t,
		plan.Validate(),
		"cannot be combined with fixed-offset actions",
	)
	plan.Actions = nil
	zero := uint64(0)
	plan.Termination = &experiment.ChainTermination{SlotSynced: &zero}
	require.ErrorContains(t, plan.Validate(), "target must be positive")
	plan.Termination = &experiment.ChainTermination{
		SlotSynced:  &target,
		BlockSynced: &target,
	}
	require.ErrorContains(t, plan.Validate(), "exactly one")
}

func TestNetworkExperimentBindsBlockTerminationToActualGeneratorOutcomes(
	t *testing.T,
) {
	t.Parallel()
	target := uint64(1)
	plan := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("reference", 5102, false, false),
	)
	plan.Workload = "reference"
	plan.MinimumNewBlocks = 1
	plan.IOProfile = &experiment.IOProfileResolution{}
	plan.Termination = &experiment.ChainTermination{BlockSynced: &target}
	plan.Generator = &experiment.GeneratorPlan{Target: "dingo"}
	require.ErrorContains(
		t,
		plan.Validate(),
		"requires actual generator outcomes for every eligible node",
	)

	plan.Nodes[0].Outcomes = &OutcomeExpectation{
		Population: OutcomePopulationActualGeneratorOffers,
		Confirmed:  1,
	}
	require.ErrorContains(
		t,
		plan.Validate(),
		"require zero static counts",
	)

	plan.Nodes[0].Outcomes = &OutcomeExpectation{Population: "unknown"}
	require.ErrorContains(t, plan.Validate(), "unknown workload outcome population")

	plan.Nodes[0].Outcomes = &OutcomeExpectation{
		Population: OutcomePopulationActualGeneratorOffers,
	}
	require.ErrorContains(
		t,
		plan.Validate(),
		"requires generator prelaunch",
	)
	plan.Termination = &experiment.ChainTermination{SlotSynced: &target}
	require.ErrorContains(
		t,
		plan.Validate(),
		"require zero static counts and an owned block-target generator",
	)
}

func TestGeneratorPrelaunchTimingMatchesWorkbench(t *testing.T) {
	t.Parallel()
	start := time.Now().UTC().Round(0).Add(time.Minute)
	shutdown := int64(90 * time.Second)
	slot := uint64(90)
	plan := NetworkExperiment{
		MeasurementNS: int64(time.Minute),
		Termination:   &experiment.ChainTermination{SlotSynced: &slot},
		IOProfile: &experiment.IOProfileResolution{
			Lifecycle: experiment.IOProfileLifecycle{
				ShutdownTimeNS: &shutdown,
			},
		},
	}
	require.Equal(
		t,
		start.Add(130*time.Second),
		selectedTerminationDeadline(start, plan),
		"selected-chain shutdown uses the pinned 40-second Workbench watchdog tolerance",
	)
	plan.Termination = nil
	require.Equal(
		t,
		start.Add(time.Minute),
		selectedTerminationDeadline(start, plan),
		"fixed measurement windows do not inherit selected-chain tolerance",
	)

	reanchored := reanchorExperimentTime(start)
	require.True(t, reanchored.Equal(start))
	require.NotEqual(t, reanchored, reanchored.Round(0))
}

func TestGeneratorPrelaunchRejectsUnsupportedContracts(t *testing.T) {
	t.Parallel()
	slot := uint64(60)
	shutdown := int64(time.Minute)
	base := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("reference", 5102, false, false),
	)
	base.Workload = "reference"
	base.Generator = &experiment.GeneratorPlan{
		ValueWorkload: &experiment.ValueWorkloadEvidence{},
	}
	base.GeneratorPrelaunch = &GeneratorPrelaunch{
		SystemStart: time.Now().Add(time.Minute),
	}
	genesisPath := "/trial/shelley-genesis.json"
	genesisDigest := fmt.Sprintf("%064x", 1)
	for index := range base.Nodes {
		base.Nodes[index].Process.InputFiles = map[string]string{
			genesisPath: genesisDigest,
		}
	}
	base.GeneratedGenesisBaseline = &GeneratedGenesisBaseline{
		Path: genesisPath, SHA256: genesisDigest, UTxOEntries: 1,
	}
	base.MinimumInitialUTxOEntries = 1
	base.Termination = &experiment.ChainTermination{SlotSynced: &slot}
	base.IOProfile = &experiment.IOProfileResolution{
		Genesis: experiment.IOProfileGenesis{
			FutureOffsetNS: int64(time.Minute),
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorDurationNS: int64(time.Minute),
			ShutdownTimeNS:      &shutdown,
		},
	}
	require.NoError(t, validateGeneratorPrelaunch(base))
	plutus := base
	plutusGenerator := *base.Generator
	plutusGenerator.ValueWorkload = nil
	plutusGenerator.PlutusWorkload = &experiment.PlutusWorkloadEvidence{}
	plutus.Generator = &plutusGenerator
	require.NoError(t, validateGeneratorPrelaunch(plutus))
	block := base
	blockTarget := uint64(1)
	block.Termination = &experiment.ChainTermination{
		BlockSynced: &blockTarget,
	}
	require.NoError(t, validateGeneratorPrelaunch(block))
	require.NoError(t, validateGeneratorPrelaunch(NetworkExperiment{}))
	for name, change := range map[string]func(*NetworkExperiment){
		"zero system start": func(p *NetworkExperiment) {
			p.GeneratorPrelaunch.SystemStart = time.Time{}
		},
		"idle":              func(p *NetworkExperiment) { p.Workload = "idle" },
		"missing generator": func(p *NetworkExperiment) { p.Generator = nil },
		"missing value workload": func(p *NetworkExperiment) {
			p.Generator.ValueWorkload = nil
		},
		"plutus generator": func(p *NetworkExperiment) {
			p.Generator.PlutusWorkload = &experiment.PlutusWorkloadEvidence{}
		},
		"plutus check":        func(p *NetworkExperiment) { p.Plutus = []PlutusCheck{{}} },
		"missing profile":     func(p *NetworkExperiment) { p.IOProfile = nil },
		"missing termination": func(p *NetworkExperiment) { p.Termination = nil },
		"missing baseline": func(p *NetworkExperiment) {
			p.GeneratedGenesisBaseline = nil
		},
		"epoch query baseline": func(p *NetworkExperiment) {
			p.MinimumEpochTransitions = 1
		},
		"zero future offset": func(p *NetworkExperiment) {
			p.IOProfile.Genesis.FutureOffsetNS = 0
		},
		"missing shutdown": func(p *NetworkExperiment) {
			p.IOProfile.Lifecycle.ShutdownTimeNS = nil
		},
		"unequal shutdown": func(p *NetworkExperiment) {
			value := int64(90 * time.Second)
			p.IOProfile.Lifecycle.ShutdownTimeNS = &value
		},
	} {
		t.Run(name, func(t *testing.T) {
			plan := base
			generator := *base.Generator
			profile := *base.IOProfile
			prelaunch := *base.GeneratorPrelaunch
			baseline := *base.GeneratedGenesisBaseline
			plan.Generator = &generator
			plan.IOProfile = &profile
			plan.GeneratorPrelaunch = &prelaunch
			plan.GeneratedGenesisBaseline = &baseline
			change(&plan)
			require.ErrorContains(
				t,
				validateGeneratorPrelaunch(plan),
				"generator prelaunch requires",
			)
		})
	}
}

func TestAwaitExperimentTerminationRequiresEveryConnectedSelectedChain(
	t *testing.T,
) {
	t.Parallel()
	target := uint64(8)
	group := NewChainGroup("dingo", "reference")
	for _, name := range []string{"dingo", "reference"} {
		group.Chain(name).Connected()
	}
	dingo := hdr(90, target, 'd')
	group.Chain("dingo").RollForward(dingo, tipOf(dingo))
	require.False(
		t,
		terminationSatisfied(
			experiment.ChainTermination{BlockSynced: &target},
			group.Snapshots(),
		),
		"one node reaching the target cannot end the measurement",
	)
	reference := hdr(90, target+1, 'r')
	group.Chain("reference").RollForward(reference, tipOf(reference))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	snapshots, err := awaitExperimentTermination(
		ctx,
		group,
		experiment.ChainTermination{BlockSynced: &target},
	)
	require.NoError(t, err)
	require.Len(t, snapshots, 2)

	slot := uint64(90)
	require.True(
		t,
		terminationSatisfied(
			experiment.ChainTermination{SlotSynced: &slot},
			snapshots,
		),
		"slot equality satisfies the upstream selected-chain condition",
	)
	group.Chain("reference").Disconnected(errors.New("lost session"))
	require.False(
		t,
		terminationSatisfied(
			experiment.ChainTermination{SlotSynced: &slot},
			group.Snapshots(),
		),
		"a disconnected selected-chain observer cannot end the measurement",
	)
}

func TestNetworkExperimentRejectsNoMeasuredNodes(t *testing.T) {
	t.Parallel()
	plan := topologyExperiment(
		topologyExperimentNode("verifier", 5101, false, false),
	)
	require.ErrorContains(
		t,
		plan.Validate(),
		"at least one explicitly eligible node",
	)
}

func TestNetworkExperimentRequiresResolvedProfileForIOAnalysis(t *testing.T) {
	t.Parallel()
	plan := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("reference", 5102, false, false),
	)
	plan.IOAnalysis = &experiment.IOAnalysisPlan{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	require.ErrorContains(
		t,
		plan.Validate(),
		"IO analysis requires a resolved IO profile",
	)
}

func TestNetworkExperimentRequiresResolvedProfileForIOPlutusWorkload(
	t *testing.T,
) {
	t.Parallel()
	plan := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("reference", 5102, false, false),
	)
	plan.Workload = "reference"
	plan.MinimumNewBlocks = 1
	plan.Nodes[0].Endpoint.Role = "producer"
	plan.Generator = &experiment.GeneratorPlan{
		Target: "dingo", Endpoint: "127.0.0.1:5101",
		Destinations: []experiment.GeneratorDestination{{
			Target: "dingo", Endpoint: "127.0.0.1:5101",
		}},
		PlutusWorkload: &experiment.PlutusWorkloadEvidence{},
	}
	require.ErrorContains(
		t,
		plan.Validate(),
		"Plutus workload requires a resolved IO profile",
	)
}

func TestIOGeneratorDestinationsCoverEveryMeasuredProducer(t *testing.T) {
	t.Parallel()
	plan := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("dingo-2", 5102, true, true),
		topologyExperimentNode("verifier", 5103, false, false),
	)
	plan.Nodes[0].Endpoint.Role = "producer"
	plan.Nodes[1].Endpoint.Role = "producer"
	plan.Nodes[0].ProfileName = "node-0"
	plan.Nodes[1].ProfileName = "node-1"
	plan.Workload = "reference"
	plan.MinimumNewBlocks = 1
	plan.Generator = &experiment.GeneratorPlan{
		Target: "dingo", Endpoint: "127.0.0.1:5101",
		Destinations: []experiment.GeneratorDestination{{
			Target: "dingo", Endpoint: "127.0.0.1:5101", ProfileName: "node-0",
		}},
	}
	plan.IOProfile = &experiment.IOProfileResolution{
		Topology: experiment.IOProfileTopology{
			Hosts: 2,
		},
	}
	plan.Generator.Destinations = nil
	require.ErrorContains(
		t,
		plan.Validate(),
		"requires explicit generator destinations",
	)
	plan.Generator.Destinations = []experiment.GeneratorDestination{{
		Target: "dingo", Endpoint: "127.0.0.1:5101", ProfileName: "node-0",
	}}
	require.ErrorContains(
		t,
		plan.Validate(),
		"producer population",
	)
	plan.Generator.Destinations = []experiment.GeneratorDestination{
		{Target: "dingo-2", Endpoint: "127.0.0.1:5102", ProfileName: "node-0"},
		{Target: "dingo", Endpoint: "127.0.0.1:5101", ProfileName: "node-1"},
	}
	plan.Generator.Target = "dingo-2"
	plan.Generator.Endpoint = "127.0.0.1:5102"
	require.ErrorContains(
		t,
		plan.Validate(),
		"exact eligible node",
		"lexical labels cannot disguise reversed runtime destinations",
	)
	plan.Generator.Destinations = []experiment.GeneratorDestination{
		{Target: "dingo-2", Endpoint: "127.0.0.1:5102", ProfileName: "node-1"},
		{Target: "dingo", Endpoint: "127.0.0.1:5101", ProfileName: "node-0"},
	}
	require.ErrorContains(
		t,
		plan.Validate(),
		"pinned Workbench profile order",
		"a reversed declaration remains invalid even when its endpoints match",
	)
}

func TestIOPlutusWorkloadBindsResolvedGeneratorArtifact(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	writeInput := func(name string, raw []byte) experiment.IOProfileInput {
		t.Helper()
		path := filepath.Join(directory, name)
		require.NoError(t, os.WriteFile(path, raw, 0o600))
		digest := sha256.Sum256(raw)
		return experiment.IOProfileInput{
			Disposition: "artifact",
			Path:        path,
			SHA256:      fmt.Sprintf("%x", digest),
		}
	}
	costModel := make([]int64, 166)
	for i := range costModel {
		costModel[i] = int64(i + 1)
	}
	resolvedRaw, err := json.Marshal(map[string]any{
		"name": "plutuscall-loop",
		"genesis": map[string]any{
			"shelley": map[string]any{"protocolParams": map[string]any{
				"protocolVersion": map[string]uint64{"major": 10, "minor": 0},
			}},
			"alonzo": map[string]any{
				"maxBlockExUnits": map[string]uint64{
					"exUnitsMem":   62_000_000,
					"exUnitsSteps": 20_000_000_000,
				},
				"maxTxExUnits": map[string]uint64{
					"exUnitsMem":   14_000_000,
					"exUnitsSteps": 10_000_000_000,
				},
				"costModels": map[string]any{"PlutusV1": costModel},
			},
		},
		"generator": map[string]any{
			"tps": 0.4, "tx_count": 900, "inputs_per_tx": 1, "outputs_per_tx": 1,
			"tx_fee": 1_415_000, "add_tx_size": 100,
			"plutus": map[string]any{
				"type":     "LimitSaturationLoop",
				"script":   "Loop",
				"redeemer": map[string]int{"int": 1_000_000},
			},
		},
	})
	require.NoError(t, err)
	resolvedInput := writeInput("resolved-profile.json", resolvedRaw)
	protocolRaw, err := json.Marshal(map[string]any{
		"protocolVersion": map[string]uint64{"major": 10, "minor": 0},
		"costModels":      map[string]any{"PlutusV1": costModel},
		"maxBlockExecutionUnits": map[string]uint64{
			"memory": 62_000_000,
			"steps":  20_000_000_000,
		},
		"maxTxExecutionUnits": map[string]uint64{
			"memory": 14_000_000,
			"steps":  10_000_000_000,
		},
	})
	require.NoError(t, err)
	protocolInput := writeInput("protocol-parameters.json", protocolRaw)
	generatorInput := writeInput("run-script.json", []byte(`{}`))
	redeemerInput := writeInput(
		"plutus-redeemer.json",
		[]byte(`{"int":1000000}`),
	)
	derivedInput := writeInput("generator-live.json", []byte(`{}`))
	profile := experiment.IOProfileResolution{
		SourceRevision: experiment.IOProfileSourceRevision,
		Name:           "plutuscall-loop",
		Plutus: &experiment.IOProfilePlutus{
			Type:                  "LimitSaturationLoop",
			Script:                "Loop",
			Redeemer:              json.RawMessage(`{"int":1000000}`),
			TransactionsPerSecond: "2/5",
			TransactionCount:      900,
			InputsPerTx:           1,
			OutputsPerTx:          1,
			FeeLovelace:           1_415_000,
		},
		Inputs: map[string]experiment.IOProfileInput{
			"resolved-profile":    resolvedInput,
			"protocol-parameters": protocolInput,
			"generator":           generatorInput,
			"plutus-redeemer":     redeemerInput,
		},
	}
	budget, err := experiment.ResolveIOProfilePlutusBudget(profile)
	require.NoError(t, err)
	protocol, err := experiment.ResolveIOProfilePlutusProtocol(profile)
	require.NoError(t, err)
	shelleyPath := filepath.Join(directory, "shelley-genesis.json")
	shelleyRaw, err := os.ReadFile(filepath.Join(
		"..", "..", "..", "config", "cardano", "devnet", "shelley-genesis.json",
	))
	require.NoError(t, err)
	var shelleyDocument map[string]any
	require.NoError(t, json.Unmarshal(shelleyRaw, &shelleyDocument))
	shelleyDocument["protocolParams"].(map[string]any)["protocolVersion"] =
		map[string]uint64{"major": 10, "minor": 0}
	shelleyRaw, err = json.Marshal(shelleyDocument)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(shelleyPath, shelleyRaw, 0o600))
	alonzoPath := filepath.Join(directory, "alonzo-genesis.json")
	alonzoRaw, err := json.Marshal(map[string]any{
		"lovelacePerUTxOWord": 34482, "maxValueSize": 5000,
		"collateralPercentage": 150, "maxCollateralInputs": 3,
		"executionPrices": map[string]any{
			"priceSteps": map[string]uint64{
				"numerator":   721,
				"denominator": 10_000_000,
			},
			"priceMemory": map[string]uint64{
				"numerator":   577,
				"denominator": 10_000,
			},
		},
		"maxTxExUnits": map[string]uint64{
			"exUnitsMem":   10_000_000,
			"exUnitsSteps": 10_000_000_000,
		},
		"maxBlockExUnits": map[string]uint64{
			"exUnitsMem":   50_000_000,
			"exUnitsSteps": 40_000_000_000,
		},
		"costModels": map[string]any{"PlutusV1": make([]int64, 166)},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(alonzoPath, alonzoRaw, 0o600))
	require.NoError(t, experiment.ApplyPlutusProtocolGenesis(
		shelleyPath, alonzoPath, protocol,
	))
	shelleyDigest, err := experiment.FileSHA256(shelleyPath)
	require.NoError(t, err)
	alonzoDigest, err := experiment.FileSHA256(alonzoPath)
	require.NoError(t, err)
	configPath := filepath.Join(directory, "reference-config.json")
	configRaw, err := json.Marshal(map[string]any{
		"Protocol": "Cardano", "ShelleyGenesisFile": filepath.Base(shelleyPath),
		"AlonzoGenesisFile": filepath.Base(alonzoPath),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(configPath, configRaw, 0o600))
	configDigest, err := experiment.FileSHA256(configPath)
	require.NoError(t, err)
	dingoYAMLPath := filepath.Join(directory, "dingo.yaml")
	dingoYAML := []byte("cardanoConfig: " + configPath + "\n")
	require.NoError(t, os.WriteFile(dingoYAMLPath, dingoYAML, 0o600))
	dingoYAMLDigest, err := experiment.FileSHA256(dingoYAMLPath)
	require.NoError(t, err)
	processInputs := map[string]string{
		generatorInput.Path: generatorInput.SHA256,
		derivedInput.Path:   derivedInput.SHA256,
		redeemerInput.Path:  redeemerInput.SHA256,
		shelleyPath:         shelleyDigest,
		alonzoPath:          alonzoDigest,
		configPath:          configDigest,
		dingoYAMLPath:       dingoYAMLDigest,
	}
	nodeInputs := make(map[string]string, len(processInputs))
	for path, digest := range processInputs {
		nodeInputs[path] = digest
	}
	nodes := []ExperimentNode{{
		Process: experiment.ProcessSpec{
			Name: "reference", Arguments: []string{"run", "--config", configPath},
			InputFiles: nodeInputs,
		},
		Endpoint: NodeEndpoint{Name: "reference", IsReference: true},
	}, {
		Process: experiment.ProcessSpec{
			Name: "dingo", Arguments: []string{"--config", dingoYAMLPath},
			InputFiles: nodeInputs,
		},
		Endpoint: NodeEndpoint{Name: "dingo", IsDingo: true},
	}}
	generator := experiment.GeneratorPlan{
		Process: experiment.ProcessSpec{
			Arguments:  []string{"json_highlevel", derivedInput.Path},
			InputFiles: processInputs,
		},
		PlutusWorkload: &experiment.PlutusWorkloadEvidence{
			SourceRevision:        experiment.IOProfileSourceRevision,
			ProfileName:           "plutuscall-loop",
			SourceGeneratorPath:   generatorInput.Path,
			SourceGeneratorSHA256: generatorInput.SHA256,
			GeneratorScriptSHA256: derivedInput.SHA256,
			Workload:              *profile.Plutus,
			RedeemerPath:          redeemerInput.Path,
			ShelleyGenesisPath:    shelleyPath,
			ShelleyGenesisSHA256:  shelleyDigest,
			AlonzoGenesisPath:     alonzoPath,
			AlonzoGenesisSHA256:   alonzoDigest,
			Budget:                budget,
		},
	}
	require.NoError(t, validateIOPlutusWorkload(profile, generator, nodes))

	delete(nodes[0].Process.InputFiles, alonzoPath)
	require.ErrorContains(
		t,
		validateIOPlutusWorkload(profile, generator, nodes),
		"not bound to node reference",
	)
	nodes[0].Process.InputFiles[alonzoPath] = alonzoDigest

	generator.PlutusWorkload.Budget.BudgetPerBlock.Memory++
	require.ErrorContains(
		t,
		validateIOPlutusWorkload(profile, generator, nodes),
		"budget differs",
	)
	generator.PlutusWorkload.Budget = budget

	generator.PlutusWorkload.ProfileName = "plutuscall-secp-ecdsa"
	require.ErrorContains(
		t,
		validateIOPlutusWorkload(profile, generator, nodes),
		"differs from its resolved IO profile",
	)
	generator.PlutusWorkload.ProfileName = profile.Name
	profile.Plutus.InputsPerTx = 2
	require.ErrorContains(
		t,
		validateIOPlutusWorkload(profile, generator, nodes),
		"requires one script input per transaction",
	)
	profile.Plutus.InputsPerTx = 1
	profile.Inputs["generator"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: "/trial/other.json", SHA256: generatorInput.SHA256,
	}
	require.ErrorContains(
		t,
		validateIOPlutusWorkload(profile, generator, nodes),
		"not bound to the resolved generator artifact",
	)
}

func TestNetworkExperimentAcceptsPinnedIOAnalysis(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "locli-report.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"cdfMetric":{}}`), 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	plan := topologyExperiment(
		topologyExperimentNode("dingo", 5101, true, true),
		topologyExperimentNode("reference", 5102, false, false),
	)
	plan.Workload = "reference"
	plan.MinimumNewBlocks = 1
	plan.Nodes[0].Endpoint.Role = "producer"
	plan.Nodes[0].ProfileName = "node-0"
	require.Zero(t, plan.MeasurementNS%int64(time.Second))
	transactionCount := uint64(
		plan.MeasurementNS / int64(time.Second) * 15,
	)
	generatorArtifact := map[string]any{
		"epochs": 1, "init_cooldown": 0, "tps": 15,
		"tx_count": transactionCount, "inputs_per_tx": 2,
		"outputs_per_tx": 2, "tx_fee": 1_000_000,
		"add_tx_size": 100,
	}
	generatorPath := filepath.Join(filepath.Dir(path), "generator.json")
	generatorRaw, err := json.Marshal(generatorArtifact)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(generatorPath, generatorRaw, 0o600))
	generatorDigest, err := experiment.FileSHA256(generatorPath)
	require.NoError(t, err)
	plan.Generator = &experiment.GeneratorPlan{
		Process: experiment.ProcessSpec{
			Name:      "generator",
			Arguments: []string{"json", generatorPath},
			InputFiles: map[string]string{
				generatorPath: generatorDigest,
			},
		},
		Target:   "dingo",
		Endpoint: "127.0.0.1:5101",
		Destinations: []experiment.GeneratorDestination{{
			Target: "dingo", Endpoint: "127.0.0.1:5101",
			ProfileName: "node-0",
		}},
		DeclaredOffers: transactionCount,
	}
	resolvedPath := filepath.Join(filepath.Dir(path), "resolved-profile.json")
	resolvedRaw, err := json.Marshal(map[string]any{
		"name": "fast", "scenario": "fixed-loaded",
		"cluster": nil,
		"composition": map[string]any{
			"locations": []string{"loopback"}, "topology": "uni-circle",
			"n_hosts": 1, "n_bft_hosts": 0, "n_pool_hosts": 1,
			"n_singular_hosts": 1, "n_dense_hosts": 0,
			"dense_pool_density": 1, "n_pools": 1,
			"n_singular_pools": 1, "n_dense_pools": 0,
			"with_proxy": false, "with_explorer": false,
		},
		"genesis": map[string]any{
			"slot_duration": 1, "epoch_length": 600,
			"active_slots_coeff": 0.05, "parameter_k": 3,
			"utxo_keys": 1, "per_pool_balance": 1_000_000_000_000_000,
			"pool_coin":     1_000_000_000_000_000,
			"funds_balance": 10_000_000_000_000,
			"utxo":          0, "dreps": 0,
		},
		"generator": generatorArtifact,
		"tracer": map[string]any{
			"ekg": false, "withresources": false, "timeseries": false,
		},
		"workloads": []any{},
		"node": map[string]any{
			"shutdown_on_slot_synced": nil, "shutdown_on_block_synced": nil,
			"utxo_lsmt": false, "ssd_directory": nil,
			"tracer": false, "tracing_backend": "trace-dispatcher",
			"rts_flags_override": []string{}, "heap_limit": nil,
			"verbatim": map[string]any{"EnableP2P": true},
		},
		"derived": map[string]any{
			"delegators_effective": 1, "utxo_stuffed": 0,
			"supply_delegated":      1_000_000_000_000_000,
			"supply_total":          1_010_000_000_000_000,
			"genesis_future_offset": 0,
			"generator_duration":    plan.MeasurementNS / int64(time.Second),
			"shutdown_time":         nil,
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(resolvedPath, resolvedRaw, 0o600))
	resolvedDigest, err := experiment.FileSHA256(resolvedPath)
	require.NoError(t, err)
	topologyPath := filepath.Join(filepath.Dir(path), "topology.json")
	topologyRaw, err := json.Marshal(map[string]any{
		"coreNodes": []map[string]any{{
			"name": "node-0", "nodeId": 0, "region": "loopback",
			"producers": []string{}, "org": "IOHK",
			"pools": 1, "stakePool": true,
		}},
		"relayNodes": []any{},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(topologyPath, topologyRaw, 0o600))
	topologyDigest, err := experiment.FileSHA256(topologyPath)
	require.NoError(t, err)
	plan.Nodes[0].Process.InputFiles = map[string]string{
		path: digest, resolvedPath: resolvedDigest,
		topologyPath: topologyDigest,
	}
	profileInputs := map[string]experiment.IOProfileInput{}
	for _, name := range []string{
		"resolved-profile", "genesis", "protocol-parameters", "topology",
		"dataset", "generator", "filters", "snapshot-policy",
		"node-configuration",
	} {
		profileInputs[name] = experiment.IOProfileInput{
			Disposition: "not-applicable",
			Reason:      "not used by this validation fixture",
		}
	}
	profileInputs["resolved-profile"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: resolvedPath, SHA256: resolvedDigest,
	}
	profileInputs["generator"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: generatorPath, SHA256: generatorDigest,
	}
	profileInputs["topology"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: topologyPath, SHA256: topologyDigest,
	}
	plan.IOProfile = &experiment.IOProfileResolution{
		SourceRevision:     experiment.IOProfileSourceRevision,
		Name:               "fast",
		Family:             "profilesEmpty",
		Scenario:           "fixed-loaded",
		EnableP2P:          true,
		PopulationIdentity: experiment.IOProfilePopulationDefined,
		MeasurementNS:      plan.MeasurementNS,
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: 1_000_000_000, EpochLength: 600,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 3,
			UTxOKeys: 1, PerPoolBalance: 1_000_000_000_000_000,
			DelegatedSupply: 1_000_000_000_000_000,
			FundsBalance:    10_000_000_000_000,
			TotalSupply:     1_010_000_000_000_000,
			StakeDelegators: 1,
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs: 1, GeneratorDurationNS: plan.MeasurementNS,
		},
		Topology: experiment.IOProfileTopology{
			Locations: []string{"loopback"}, Kind: "uni-circle",
			Hosts: 1, PoolHosts: 1, SingularHosts: 1,
			DensePoolDensity: 1, Pools: 1, SingularPools: 1,
		},
		Generator: experiment.IOProfileGenerator{
			TransactionsPerSecond: "15",
			TransactionCount:      transactionCount,
			InputsPerTx:           2, OutputsPerTx: 2, FeeLovelace: 1_000_000,
			MinimumUTxOLovelace: 10_000_000, AddTxSize: 100, TTL: 1_000_000,
		},
		Tracer:    &experiment.IOProfileTracer{},
		Workloads: []experiment.IOProfileWorkload{},
		ReferenceNode: experiment.IOProfileReferenceNode{
			TracingBackend:   "trace-dispatcher",
			RTSFlagsOverride: []string{},
		},
		Inputs: profileInputs,
		ArtifactRevisions: map[string]string{
			"cardano-node": experiment.IOProfileSourceRevision,
		},
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"dingo": {
				StorageBackend:        "immutable-db",
				RuntimeOptions:        []string{},
				TracingMode:           "structured",
				SnapshotPolicy:        experiment.IOProfileSnapshotsScheduled,
				SnapshotIntervalSlots: 4230,
				SnapshotOffsetSlots:   1000,
				SnapshotRetention:     2,
			},
		},
	}
	plan.IOAnalysis = &experiment.IOAnalysisPlan{
		SourceRevision:        experiment.IOProfileSourceRevision,
		ReferenceReport:       path,
		ReferenceReportSHA256: digest,
	}
	plan.Nodes[0].RequireNative = true
	firstSnapshotSlot := uint64(1000)
	plan.Actions = []NetworkAction{{
		ID: "profile-snapshots", Node: "dingo", Kind: "snapshot",
		AtSlot: &firstSnapshotSlot, EverySlots: 4230,
		TimeoutNS:         int64(10 * time.Second),
		BarkURL:           "http://127.0.0.1:5199",
		SnapshotDirectory: "/trial/snapshots",
	}}
	profileDigests, err := plan.IOProfile.DeclaredArtifactDigests()
	require.NoError(t, err)
	for i := range plan.Nodes {
		inputs := maps.Clone(plan.Nodes[i].Process.InputFiles)
		if inputs == nil {
			inputs = make(map[string]string)
		}
		for inputPath, inputDigest := range profileDigests {
			inputs[inputPath] = inputDigest
		}
		plan.Nodes[i].Process.InputFiles = inputs
	}
	for inputPath, inputDigest := range profileDigests {
		plan.Generator.Process.InputFiles[inputPath] = inputDigest
	}

	require.NoError(t, plan.Validate())

	candidate := plan
	generator := *plan.Generator
	generator.Process.InputFiles = maps.Clone(plan.Generator.Process.InputFiles)
	delete(generator.Process.InputFiles, topologyPath)
	candidate.Generator = &generator
	require.ErrorContains(
		t,
		candidate.Validate(),
		"fixed-loaded generator lacks exact IO profile input",
	)
}

func TestManagedReferenceTracerBindsForwardedProcessOwners(t *testing.T) {
	t.Parallel()
	const digest = "0123456789abcdef0123456789abcdef" +
		"0123456789abcdef0123456789abcdef"
	root := t.TempDir()
	tracerDirectory := filepath.Join(root, "tracer")
	configPath := filepath.Join(root, "tracer-config.json")
	metricsPath := filepath.Join(root, "metrics-help.json")
	socket := filepath.Join(tracerDirectory, "tracer.socket")
	plan := NetworkExperiment{
		NetworkMagic: 42,
		Workload:     "reference",
		IOProfile: &experiment.IOProfileResolution{
			Name: "forwarded-live-profile", Scenario: "fixed-loaded",
			Tracer: &experiment.IOProfileTracer{},
			ReferenceNode: experiment.IOProfileReferenceNode{
				TraceForwarding: true,
			},
		},
		Generator: &experiment.GeneratorPlan{
			Process: experiment.ProcessSpec{Arguments: []string{
				"json", "/inputs/generator.json", "--cardano-tracer", socket,
			}},
			TracerSocket: socket,
		},
		Nodes: []ExperimentNode{{
			Process: experiment.ProcessSpec{
				Name: "reference-0",
				Arguments: []string{
					"run", "--tracer-socket-path-connect", socket,
				},
				Environment: []string{
					"TRACE_DISPATCHER_LOGGING_HOSTNAME=reference-0",
				},
			},
			Endpoint: NodeEndpoint{IsReference: true},
			ReferenceTxConfiguration: &experiment.ReferenceTxConfiguration{
				TraceForwarding: true,
			},
		}},
	}
	plan.ReferenceTracer = &ManagedReferenceTracerPlan{
		Profile: "forwarded-live-profile",
		Process: experiment.ProcessSpec{
			Name: "reference-tracer", Executable: filepath.Join(root, "cardano-tracer"),
			SHA256: digest, Arguments: []string{"--config", configPath},
			Directory: tracerDirectory, StateDirectory: tracerDirectory,
			InputFiles: map[string]string{
				configPath:  digest,
				metricsPath: digest,
			},
			Generation: 1,
		},
		Configuration: ReferenceTracerInput{Path: configPath, SHA256: digest},
		MetricsHelp:   ReferenceTracerInput{Path: metricsPath, SHA256: digest},
		NetworkMagic:  42, TraceForwarding: true,
		EKGPort: 3100, PrometheusPort: 3200,
		ExpectedLogDirectories: []string{"reference-0", "TxGenerator"},
	}
	require.NoError(t, plan.validateManagedReferenceTracer())

	idle := plan
	idleProfile := *plan.IOProfile
	idleProfile.Scenario = "idle"
	idle.IOProfile = &idleProfile
	idle.Workload = "idle"
	idle.Generator = nil
	idleTracer := *plan.ReferenceTracer
	idleTracer.ExpectedLogDirectories = []string{"reference-0"}
	idle.ReferenceTracer = &idleTracer
	require.NoError(t, idle.validateManagedReferenceTracer())

	idle.Generator = plan.Generator
	require.ErrorContains(
		t,
		idle.validateManagedReferenceTracer(),
		"without a generator",
	)
	idle.Generator = nil
	idle.Workload = "reference"
	require.ErrorContains(
		t,
		idle.validateManagedReferenceTracer(),
		"idle workload",
	)

	missingForwardingConfig := plan
	missingForwardingConfig.Nodes = slices.Clone(plan.Nodes)
	missingForwardingConfig.Nodes[0].ReferenceTxConfiguration = nil
	require.ErrorContains(
		t,
		missingForwardingConfig.validateManagedReferenceTracer(),
		"reference node forwarding is not bound",
	)

	originalTracer := plan.ReferenceTracer
	extraProcessState := *originalTracer
	extraProcessState.Process.Environment = []string{"UNDECLARED=1"}
	plan.ReferenceTracer = &extraProcessState
	require.ErrorContains(
		t,
		plan.validateManagedReferenceTracer(),
		"process differs",
	)
	plan.ReferenceTracer = originalTracer

	unmanagedProfile := *plan.IOProfile
	unmanagedProfile.ReferenceNode.TraceForwarding = false
	unmanagedGenerator := plan
	unmanagedGenerator.IOProfile = &unmanagedProfile
	unmanagedGenerator.ReferenceTracer = nil
	unmanagedGenerator.Nodes = nil
	require.ErrorContains(
		t,
		unmanagedGenerator.validateManagedReferenceTracer(),
		"generator forwarding requires a managed reference tracer",
	)
	for _, argument := range []string{"-t" + socket, "-t=" + socket} {
		attached := unmanagedGenerator
		generator := *plan.Generator
		generator.Process.Arguments = []string{
			"json", "/inputs/generator.json", argument,
		}
		generator.TracerSocket = ""
		attached.Generator = &generator
		require.ErrorContains(
			t,
			attached.validateManagedReferenceTracer(),
			"generator forwarding requires a managed reference tracer",
		)
	}

	unmanagedNode := plan
	unmanagedNode.IOProfile = &unmanagedProfile
	unmanagedNode.ReferenceTracer = nil
	unmanagedNode.Generator = nil
	require.ErrorContains(
		t,
		unmanagedNode.validateManagedReferenceTracer(),
		"reference node forwarding requires a managed reference tracer",
	)
	unmanagedEqualNode := unmanagedNode
	unmanagedEqualNode.Nodes = slices.Clone(plan.Nodes)
	unmanagedEqualNode.Nodes[0].Process.Arguments = []string{
		"run", "--tracer-socket-path-connect=" + socket,
	}
	unmanagedEqualNode.Nodes[0].Process.Environment = nil
	unmanagedEqualNode.Nodes[0].ReferenceTxConfiguration = nil
	require.ErrorContains(
		t,
		unmanagedEqualNode.validateManagedReferenceTracer(),
		"reference node forwarding requires a managed reference tracer",
	)

	conflictingNodeSocket := plan
	conflictingNodeSocket.Nodes = slices.Clone(plan.Nodes)
	conflictingNodeSocket.Nodes[0].Process.Arguments = append(
		slices.Clone(plan.Nodes[0].Process.Arguments),
		"--tracer-socket-path-connect",
		socket+".other",
	)
	require.ErrorContains(
		t,
		conflictingNodeSocket.validateManagedReferenceTracer(),
		"reference node forwarding is not bound",
	)

	conflictingNodeOwner := plan
	conflictingNodeOwner.Nodes = slices.Clone(plan.Nodes)
	conflictingNodeOwner.Nodes[0].Process.Environment = append(
		slices.Clone(plan.Nodes[0].Process.Environment),
		"TRACE_DISPATCHER_LOGGING_HOSTNAME=other",
	)
	require.ErrorContains(
		t,
		conflictingNodeOwner.validateManagedReferenceTracer(),
		"reference node forwarding is not bound",
	)

	conflictingGenerator := plan
	generator := *plan.Generator
	generator.Process.Arguments = append(
		slices.Clone(plan.Generator.Process.Arguments),
		"--cardano-tracer",
		socket+".other",
	)
	conflictingGenerator.Generator = &generator
	require.ErrorContains(
		t,
		conflictingGenerator.validateManagedReferenceTracer(),
		"generator forwarding is not bound",
	)
	attachedGenerator := plan
	generator = *plan.Generator
	generator.Process.Arguments = append(
		slices.Clone(plan.Generator.Process.Arguments),
		"-t"+socket+".other",
	)
	attachedGenerator.Generator = &generator
	require.ErrorContains(
		t,
		attachedGenerator.validateManagedReferenceTracer(),
		"generator forwarding is not bound",
	)

	plan.Generator.Process.Arguments[3] += ".other"
	require.ErrorContains(
		t,
		plan.validateManagedReferenceTracer(),
		"generator forwarding is not bound",
	)
}

func TestIOProfileSubmissionStartupBindsEligibleProcess(t *testing.T) {
	t.Parallel()
	zero := int64(0)
	one := int64(1)
	configuration := []byte(
		`{"TxSubmissionInitDelay":0,"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":true,"TraceOptions":{"":{"detail":"DDetailed","severity":"Info","backends":["Stdout MachineFormat"]},"TxSubmission.TxInbound":{"severity":"Debug"}}}`,
	)
	configurationPath := "/network/reference.json"
	configurationHash := sha256.Sum256(configuration)
	newReference := func() ExperimentNode {
		node := topologyExperimentNode("reference", 5101, false, true)
		node.Process.Arguments = []string{
			"run", "--config", configurationPath,
		}
		node.Process.InputFiles = map[string]string{
			configurationPath: hex.EncodeToString(configurationHash[:]),
		}
		node.ReferenceTxConfiguration = &experiment.ReferenceTxConfiguration{
			Path: configurationPath,
			JSON: configuration,
		}
		return node
	}
	newDingo := func() ExperimentNode {
		return topologyExperimentNode("dingo", 5101, true, true)
	}

	tests := []struct {
		name    string
		node    func() ExperimentNode
		startup *int64
		mutate  func(*ExperimentNode)
		wantErr string
	}{
		{name: "reference zero", node: newReference, startup: &zero},
		{
			name: "reference declaration missing", node: newReference,
			wantErr: "requires zero transaction-submission startup delay",
		},
		{
			name: "reference declaration mismatch", node: newReference,
			startup: &one,
			wantErr: "requires zero transaction-submission startup delay",
		},
		{
			name: "reference configuration missing", node: newReference,
			startup: &zero,
			mutate: func(node *ExperimentNode) {
				node.ReferenceTxConfiguration = nil
			},
			wantErr: "lacks its selected transaction configuration",
		},
		{
			name: "reference selects alternate configuration", node: newReference,
			startup: &zero,
			mutate: func(node *ExperimentNode) {
				node.Process.Arguments = []string{
					"run", "--config", "/network/other.json",
				}
			},
			wantErr: "ambiguous configuration arguments",
		},
		{name: "Dingo not applicable", node: newDingo},
		{
			name: "Dingo zero declaration", node: newDingo, startup: &zero,
			wantErr: "does not apply",
		},
		{
			name: "Dingo nonzero declaration", node: newDingo, startup: &one,
			wantErr: "does not apply",
		},
		{
			name: "ambiguous implementation", node: newDingo,
			mutate: func(node *ExperimentNode) {
				node.Endpoint.IsReference = true
			},
			wantErr: "ambiguous implementation",
		},
		{
			name: "missing implementation", node: newDingo,
			mutate: func(node *ExperimentNode) {
				node.Endpoint.IsDingo = false
			},
			wantErr: "ambiguous implementation",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			node := test.node()
			if test.mutate != nil {
				test.mutate(&node)
			}
			profile := &experiment.IOProfileResolution{
				Lifecycle: experiment.IOProfileLifecycle{
					InitCooldownNS: int64(5 * time.Second),
				},
				NodeSettings: map[string]experiment.IOProfileNodeSettings{
					node.Process.Name: {
						TransactionSubmissionStartupNS: test.startup,
					},
				},
			}
			err := validateIOProfileProcessSettings(
				profile,
				[]ExperimentNode{node},
			)
			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestMeasuredExperimentEndpointsExcludeCorrectnessVerifier(t *testing.T) {
	t.Parallel()
	dingo := topologyExperimentNode("dingo", 5101, true, true)
	verifier := topologyExperimentNode("verifier", 5102, false, false)
	require.Equal(
		t,
		[]NodeEndpoint{dingo.Endpoint},
		measuredExperimentEndpoints([]ExperimentNode{dingo, verifier}),
		"the correctness verifier must not enter measured endpoints",
	)
}

func TestExperimentHeaderAboveSupportsSoloMeasurement(t *testing.T) {
	t.Parallel()
	group := NewChainGroup("dingo")
	node := group.Chain("dingo")
	node.Connected()
	want := hdr(241, 44, 'a')
	node.RollForward(want, tipOf(want))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	got, err := awaitExperimentHeaderAbove(
		ctx,
		group,
		"solo progress",
		240,
	)
	require.NoError(
		t,
		err,
		"one connected measured chain must establish progress",
	)
	require.Equal(t, want, got)
}

func TestStableExperimentHeaderSupportsSoloMeasurement(t *testing.T) {
	t.Parallel()
	want := hdr(241, 44, 'a')
	snapshot := ChainSnapshot{
		Node:      "dingo",
		Connected: true,
		Headers:   []ObservedHeader{want},
		Tip: ChainTip{
			SlotNumber:  243,
			BlockNumber: 46,
			Hash:        []byte{'b'},
		},
	}
	got, ok := stableExperimentHeader([]ChainSnapshot{snapshot}, 240, 2)
	require.True(
		t,
		ok,
		"one measured chain at the declared depth must be stable",
	)
	require.Equal(t, want, got)

	snapshot.Tip.BlockNumber = 45
	_, ok = stableExperimentHeader([]ChainSnapshot{snapshot}, 240, 2)
	require.False(t, ok, "the measured chain must reach the declared depth")
	snapshot.Tip.BlockNumber = 46
	snapshot.Connected = false
	_, ok = stableExperimentHeader([]ChainSnapshot{snapshot}, 240, 2)
	require.False(
		t,
		ok,
		"a disconnected measured node cannot establish stability",
	)
}

func topologyExperiment(nodes ...ExperimentNode) NetworkExperiment {
	return NetworkExperiment{
		Version:           1,
		ID:                "topology",
		ArtifactDirectory: "/trial",
		MeasurementNS:     int64(time.Minute),
		ReadinessNS:       int64(time.Second),
		DrainNS:           int64(time.Second),
		HostCachePolicy:   "uncontrolled",
		StabilityBlocks:   1,
		BodyQueueCapacity: 1,
		Nodes:             nodes,
		Workload:          "idle",
	}
}

func topologyExperimentNode(
	name string,
	port int,
	dingo bool,
	eligible bool,
) ExperimentNode {
	node := ExperimentNode{
		Process: experiment.ProcessSpec{
			Name:           name,
			StateDirectory: "/trial/" + name,
		},
		Mode: "managed",
		Endpoint: NodeEndpoint{
			Name:        name,
			Address:     "127.0.0.1:" + fmt.Sprint(port),
			Role:        "relay",
			IsDingo:     dingo,
			IsReference: !dingo,
		},
		NtC:         "/trial/" + name + ".socket",
		Eligible:    eligible,
		StatePolicy: "fresh",
	}
	if eligible {
		node.Outcomes = &OutcomeExpectation{}
	}
	return node
}
