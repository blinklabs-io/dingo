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
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestLiveGenesisCoefficientPreservesOriginalAndOnlyChangesDeclaredField(
	t *testing.T,
) {
	t.Parallel()
	original, err := cardano.EmbeddedConfigFS.ReadFile(
		"devnet/shelley-genesis.json",
	)
	require.NoError(t, err)
	unchanged, err := liveShelleyGenesisSpecification(nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, original, unchanged)
	coefficient := 0.8
	changed, err := liveShelleyGenesisSpecification(&coefficient, nil, nil)
	require.NoError(t, err)
	var before, after map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(original, &before))
	require.NoError(t, json.Unmarshal(changed, &after))
	require.Len(t, after, len(before))
	require.JSONEq(t, `0.8`, string(after["activeSlotsCoeff"]))
	for key, raw := range before {
		if key == "activeSlotsCoeff" {
			continue
		}
		var expected, actual bytes.Buffer
		require.NoError(t, json.Compact(&expected, raw))
		require.NoError(t, json.Compact(&actual, after[key]))
		require.Equal(t, expected.Bytes(), actual.Bytes(), key)
	}
	again, err := cardano.EmbeddedConfigFS.ReadFile(
		"devnet/shelley-genesis.json",
	)
	require.NoError(t, err)
	require.Equal(t, original, again)
}

func TestLiveGenesisCoefficientRejectsInvalidElectionProbability(t *testing.T) {
	t.Parallel()
	for _, value := range []float64{0, -0.2, 1.01, math.NaN(), math.Inf(1), math.Inf(-1)} {
		_, err := liveShelleyGenesisSpecification(&value, nil, nil)
		require.Error(t, err)
	}
	coefficient := 1.0
	_, err := liveShelleyGenesisSpecification(&coefficient, nil, nil)
	require.NoError(t, err)
}

func TestLiveGenesisCoefficientUsesTheNodeEpochSafetyValidation(t *testing.T) {
	t.Parallel()
	for _, coefficient := range []float64{0.2, 0.8} {
		raw, err := liveShelleyGenesisSpecification(&coefficient, nil, nil)
		require.NoError(t, err)
		directory := t.TempDir()
		genesis := filepath.Join(directory, "shelley.json")
		require.NoError(t, os.WriteFile(genesis, raw, 0o600))
		config, err := json.Marshal(
			map[string]string{
				"Protocol":           "Cardano",
				"ShelleyGenesisFile": genesis,
			},
		)
		require.NoError(t, err)
		path := filepath.Join(directory, "config.json")
		require.NoError(t, os.WriteFile(path, config, 0o600))
		_, err = cardano.NewCardanoNodeConfigFromFile(path)
		if coefficient == 0.2 {
			require.ErrorContains(t, err, "randomness stabilisation window")
		} else {
			require.NoError(t, err)
		}
	}
}

func TestLiveShelleyGenesisAppliesPlutusProtocolVersion(t *testing.T) {
	t.Parallel()
	coefficient := 0.05
	raw, err := liveShelleyGenesisSpecification(
		&coefficient,
		nil,
		&experiment.PlutusProtocolConfiguration{
			Expectation: experiment.PlutusBudgetExpectation{
				ProtocolVersionMajor: 10,
				ProtocolVersionMinor: 2,
			},
		},
	)
	require.NoError(t, err)
	var genesis struct {
		ProtocolParams struct {
			ProtocolVersion struct {
				Major uint64 `json:"major"`
				Minor uint64 `json:"minor"`
			} `json:"protocolVersion"`
		} `json:"protocolParams"`
	}
	require.NoError(t, json.Unmarshal(raw, &genesis))
	require.EqualValues(t, 10, genesis.ProtocolParams.ProtocolVersion.Major)
	require.EqualValues(t, 2, genesis.ProtocolParams.ProtocolVersion.Minor)
}

func liveIOProfileGenerator() experiment.IOProfileGenerator {
	return experiment.IOProfileGenerator{
		TransactionsPerSecond: "15", TransactionCount: 900,
		InputsPerTx: 2, OutputsPerTx: 2, FeeLovelace: 1_000_000,
		MinimumUTxOLovelace: 10_000_000, AddTxSize: 100, TTL: 1_000_000,
	}
}

func liveIOProfileReferenceNode() experiment.IOProfileReferenceNode {
	return experiment.IOProfileReferenceNode{
		TracingBackend:   "trace-dispatcher",
		RTSFlagsOverride: []string{},
	}
}

func TestLiveIOProfileAcceptsTraceForwardingForManagedPreparation(
	t *testing.T,
) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
		Name:          "forwarded-live-profile",
		Generator:     liveIOProfileGenerator(),
		Tracer:        &experiment.IOProfileTracer{},
		ReferenceNode: liveIOProfileReferenceNode(),
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: 1_000_000_000, EpochLength: 600,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 3,
			StakeDelegators: 1,
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs: 1, GeneratorDurationNS: 60_000_000_000,
		},
	}
	profile.ReferenceNode.TraceForwarding = true
	plan, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.NoError(t, err)
	require.True(t, plan.IOProfile.ReferenceNode.TraceForwarding)
	require.Equal(t, profile.Tracer, plan.IOProfile.Tracer)
}

func TestLiveIOProfilePreservesIdleWindowWithoutGenerator(t *testing.T) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
		Name:          "idle",
		Scenario:      "idle",
		MeasurementNS: int64(30 * time.Minute),
		Tracer: &experiment.IOProfileTracer{
			EKG: true, WithResources: true, Timeseries: true,
		},
		ReferenceNode: liveIOProfileReferenceNode(),
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: int64(time.Second), EpochLength: 600,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 3,
			StakeDelegators: 6,
		},
	}
	profile.ReferenceNode.TraceForwarding = true

	plan, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.NoError(t, err)
	require.Equal(t, profile.MeasurementNS, plan.MeasurementNS)
	require.Zero(t, plan.TransactionCount)
	require.Zero(t, plan.TransactionsPerSecond)
	require.Nil(t, plan.InitCooldownSeconds)
	require.Nil(t, plan.Termination)
	require.Equal(t, profile.Tracer, plan.IOProfile.Tracer)

	plan.GeneratorTarget = "reference"
	_, err = plan.applyIOProfile()
	require.ErrorContains(t, err, "cannot declare a generator workload")
}

func TestLiveIOProfileRejectsAuxiliaryWorkloadWithoutManagedProcess(
	t *testing.T,
) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
		ReferenceNode: liveIOProfileReferenceNode(),
		Workloads: []experiment.IOProfileWorkload{{
			Name:       "latency",
			Parameters: json.RawMessage(`{}`),
			Entrypoints: experiment.IOProfileWorkloadEntrypoints{
				Producers: "latency",
			},
		}},
	}
	require.False(t, profile.ReferenceNode.TraceForwarding)
	_, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.EqualError(
		t,
		err,
		"IO profile auxiliary workloads require a managed workload process",
	)
}

func TestLiveIOProfileDrivesGenesisAndLifecycleInputs(t *testing.T) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
		Generator:     liveIOProfileGenerator(),
		ReferenceNode: liveIOProfileReferenceNode(),
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS:         250_000_000,
			EpochLength:            1200,
			ActiveSlotsCoefficient: "1/20",
			SecurityParameter:      7,
			GenesisKeys:            0,
			UTxOKeys:               1,
			PerPoolBalance:         1_000_000_000_000_000,
			DelegatedSupply:        10_000_000_000_000_000,
			FundsBalance:           10_000_000_000_000,
			TotalSupply:            10_010_000_000_000_000,
			UTxO:                   400,
			StakeDelegators:        300,
			DReps:                  200,
			FutureOffsetNS:         100_250_000_000,
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs:     3,
			GeneratorDurationNS: 60_000_000_000,
			InitCooldownNS:      1_250_000_000,
		},
	}
	plan, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.NoError(t, err)
	require.Equal(t, int64(60_000_000_000), plan.MeasurementNS)
	require.EqualValues(t, 400, plan.StuffedUTxO)
	require.EqualValues(t, 300, *plan.StakeDelegators)
	require.Equal(t, 0.05, *plan.ActiveSlotsCoefficient)
	require.Equal(t, 1.25, *plan.InitCooldownSeconds)
	require.Equal(
		t,
		time.Date(2026, 1, 2, 3, 5, 45, 250_000_000, time.UTC),
		plan.genesisStart(time.Date(2026, 1, 2, 3, 4, 5, 999, time.UTC)),
	)
	raw, err := liveShelleyGenesisSpecification(
		plan.ActiveSlotsCoefficient,
		profile,
		nil,
	)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &fields))
	require.JSONEq(t, `0.25`, string(fields["slotLength"]))
	require.JSONEq(t, `1200`, string(fields["epochLength"]))
	require.JSONEq(t, `0.05`, string(fields["activeSlotsCoeff"]))
	require.JSONEq(t, `7`, string(fields["securityParam"]))
	directory := t.TempDir()
	genesis := filepath.Join(directory, "shelley.json")
	require.NoError(t, os.WriteFile(genesis, raw, 0o600))
	config, err := json.Marshal(map[string]string{
		"Protocol":           "Cardano",
		"ShelleyGenesisFile": genesis,
	})
	require.NoError(t, err)
	configPath := filepath.Join(directory, "config.json")
	require.NoError(t, os.WriteFile(configPath, config, 0o600))
	_, err = cardano.NewCardanoNodeConfigFromFile(configPath)
	require.NoError(t, err)
	args := referenceGenesisArguments(
		plan,
		liveProducerProfile{Pools: 10},
		plan.genesisStart(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
		"/trial/shelley-spec.json",
		*plan.StakeDelegators,
	)
	flagValue := func(name string) string {
		t.Helper()
		for i := 0; i+1 < len(args); i++ {
			if args[i] == name {
				return args[i+1]
			}
		}
		require.FailNow(t, "missing reference genesis argument", name)
		return ""
	}
	require.Equal(t, "300", flagValue("--transient-stake-delegators"))
	require.Equal(t, "400", flagValue("--stuffed-utxo"))
	require.Equal(t, "200", flagValue("--transient-drep-keys"))
	require.Equal(t, "0", flagValue("--genesis-keys"))
	require.Equal(t, "1", flagValue("--utxo-keys"))
	require.Equal(t, "10000000000000000", flagValue("--delegated-supply"))
	require.Equal(t, "10010000000000000", flagValue("--total-supply"))
	require.Equal(
		t,
		"2026-01-02T03:05:45.25Z",
		flagValue("--start-time"),
	)
}

func TestLiveIOProfileRequiresExactExecutableTopology(t *testing.T) {
	t.Parallel()
	topology := experiment.IOProfileTopology{
		Locations:        []string{"loopback"},
		Kind:             "uni-circle",
		Hosts:            3,
		PoolHosts:        3,
		SingularHosts:    3,
		DensePoolDensity: 1,
		Pools:            3,
		SingularPools:    3,
	}
	artifact := liveIOProfileTopologyFixture{
		CoreNodes: []liveIOProfileTopologyFixtureNode{
			liveIOProfileArtifactNode(0, []string{"node-1"}),
			liveIOProfileArtifactNode(1, []string{"node-2"}),
			liveIOProfileArtifactNode(2, []string{"node-0"}),
		},
	}
	profile := liveIOProfileFixture(t, topology, artifact)
	profileNodes, err := loadLiveIOProfileTopology(profile)
	require.NoError(t, err)
	require.Equal(t, []liveIOProfileNode{
		{
			Name:      "node-0",
			Producers: []string{"node-1"},
			Pools:     []string{"pool1"},
		},
		{
			Name:      "node-1",
			Producers: []string{"node-2"},
			Pools:     []string{"pool2"},
		},
		{
			Name:      "node-2",
			Producers: []string{"node-0"},
			Pools:     []string{"pool3"},
		},
	}, profileNodes, "profile hosts must retain distinct pool credentials")

	for _, implementation := range []string{"dingo", "reference"} {
		producer, configErr := liveProducerConfiguration(implementation)
		require.NoError(t, configErr)
		producer.Pools = 3
		nodes, resolveErr := resolveLiveIOProfileNodes(
			&liveMeasuredCluster{Implementation: implementation, Nodes: 3},
			producer,
			profileNodes,
		)
		require.NoError(t, resolveErr)
		require.NoError(t, validateLiveIOProfileTopology(
			profile,
			nodes,
			producer,
			profileNodes,
		))
		require.Equal(t, []int{5102}, nodes.peerPorts(implementation),
			"artifact producer edge must select node-1")
		require.Equal(t, []int{5103}, nodes.peerPorts(implementation+"-2"),
			"artifact producer edge must select node-2")
		require.Equal(t, []int{5101}, nodes.peerPorts(implementation+"-3"),
			"artifact producer edge must select node-0")
	}

	denseTopology := experiment.IOProfileTopology{
		Locations: []string{"loopback"}, Kind: "uni-circle", Hosts: 1,
		PoolHosts: 1, DenseHosts: 1, DensePoolDensity: 10,
		Pools: 10, DensePools: 10,
	}
	denseProfile := liveIOProfileFixture(
		t,
		denseTopology,
		liveIOProfileTopologyFixture{
			CoreNodes: []liveIOProfileTopologyFixtureNode{
				liveIOProfileArtifactNode(0, []string{}),
			},
		},
	)
	denseNodes, err := loadLiveIOProfileTopology(denseProfile)
	require.NoError(t, err)
	require.Equal(t, []string{
		"pool1", "pool2", "pool3", "pool4", "pool5",
		"pool6", "pool7", "pool8", "pool9", "pool10",
	}, denseNodes[0].Pools)
	denseProducer, err := liveProducerConfiguration("dingo")
	require.NoError(t, err)
	denseProducer.Pools = 10
	denseMeasured, err := resolveLiveIOProfileNodes(
		&liveMeasuredCluster{Implementation: "dingo", Nodes: 1},
		denseProducer,
		denseNodes,
	)
	require.NoError(t, err)
	require.NoError(t, validateLiveIOProfileTopology(
		denseProfile,
		denseMeasured,
		denseProducer,
		denseNodes,
	))
	require.Equal(t, denseNodes[0].Pools, denseMeasured[0].Pools)
	for name, pools := range map[string][]string{
		"missing":   denseMeasured[0].Pools[:9],
		"reordered": append([]string{"pool2", "pool1"}, denseMeasured[0].Pools[2:]...),
		"duplicated": append(
			[]string{"pool1", "pool1"},
			denseMeasured[0].Pools[2:]...,
		),
	} {
		changed := append([]liveBenchmarkNode(nil), denseMeasured...)
		changed[0].Pools = pools
		require.ErrorContains(
			t,
			validateLiveIOProfileTopology(
				denseProfile,
				changed,
				denseProducer,
				denseNodes,
			),
			"differs from the resolved IO profile topology",
			name,
		)
	}

	referenceDense, err := liveProducerConfiguration("reference")
	require.NoError(t, err)
	referenceDense.Pools = 10
	_, err = resolveLiveIOProfileNodes(
		&liveMeasuredCluster{Implementation: "reference", Nodes: 1},
		referenceDense,
		denseNodes,
	)
	require.ErrorContains(
		t,
		err,
		"reference benchmark process accepts exactly one",
	)

	badGraph := artifact
	badGraph.CoreNodes = append(
		[]liveIOProfileTopologyFixtureNode(nil),
		artifact.CoreNodes...,
	)
	badGraph.CoreNodes[0].Producers = []string{"node-2"}
	_, err = loadLiveIOProfileTopology(
		liveIOProfileFixture(t, topology, badGraph),
	)
	require.ErrorContains(t, err, "declared network shape")
	badPools := artifact
	badPools.CoreNodes = append(
		[]liveIOProfileTopologyFixtureNode(nil),
		artifact.CoreNodes...,
	)
	badPoolCount := 99
	badPools.CoreNodes[0].Pools = &badPoolCount
	_, err = loadLiveIOProfileTopology(
		liveIOProfileFixture(t, topology, badPools),
	)
	require.ErrorContains(t, err, "unexpected pool marker")

	hugePoolCount := uint64(1) << 63
	hugeTopology := experiment.IOProfileTopology{
		Locations: []string{"loopback"}, Kind: "uni-circle", Hosts: 1,
		PoolHosts: 1, DenseHosts: 1, DensePoolDensity: hugePoolCount,
		Pools: hugePoolCount, DensePools: hugePoolCount,
	}
	_, err = loadLiveIOProfileTopology(liveIOProfileFixture(
		t,
		hugeTopology,
		liveIOProfileTopologyFixture{
			CoreNodes: []liveIOProfileTopologyFixtureNode{
				liveIOProfileArtifactNode(0, []string{}),
			},
		},
	))
	require.ErrorContains(t, err, "pool population exceeds native limits")

	lineTopology := topology
	lineTopology.Kind = "line"
	lineTopology.Hosts = 2
	lineTopology.PoolHosts = 2
	lineTopology.SingularHosts = 2
	lineTopology.Pools = 2
	lineTopology.SingularPools = 2
	lineArtifact := liveIOProfileTopologyFixture{
		CoreNodes: []liveIOProfileTopologyFixtureNode{
			liveIOProfileArtifactNode(0, []string{}),
			liveIOProfileArtifactNode(1, []string{}),
		},
	}
	lineNodes, err := loadLiveIOProfileTopology(
		liveIOProfileFixture(t, lineTopology, lineArtifact),
	)
	require.NoError(t, err)
	require.Empty(t, lineNodes[0].Producers)
	require.Empty(t, lineNodes[1].Producers)

	remoteTopology := experiment.IOProfileTopology{
		Locations: []string{"us-east-1"}, Kind: "uni-circle", Hosts: 1,
		PoolHosts: 1, SingularHosts: 1, DensePoolDensity: 1,
		Pools: 1, SingularPools: 1,
	}
	_, err = loadLiveIOProfileTopology(liveIOProfileFixture(
		t,
		remoteTopology,
		liveIOProfileTopologyFixture{
			CoreNodes: []liveIOProfileTopologyFixtureNode{
				liveIOProfileArtifactNodeAt(0, "us-east-1", []string{}),
			},
		},
	))
	require.ErrorContains(
		t,
		err,
		"cannot reproduce the resolved IO profile placement",
	)

	profile.Inputs["topology"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: profile.Inputs["topology"].Path,
		SHA256: "deadbeef",
	}
	_, err = loadLiveIOProfileTopology(profile)
	require.ErrorContains(t, err, "digest mismatch")
}

func TestLiveDingoDensePoolConfigurationBindsEveryCredential(t *testing.T) {
	t.Parallel()
	cardanoDirectory := filepath.Join("trial", "cardano")
	singleton := map[string]any{"blockProducer": false}
	configureLiveDingoPools(singleton, cardanoDirectory, []string{"pool1"})
	require.Equal(t, true, singleton["blockProducer"])
	require.Equal(
		t,
		livePoolKeyConfiguration(cardanoDirectory, "pool1"),
		map[string]any{
			"shelleyVrfKey":                 singleton["shelleyVrfKey"],
			"shelleyKesKey":                 singleton["shelleyKesKey"],
			"shelleyOperationalCertificate": singleton["shelleyOperationalCertificate"],
		},
	)
	require.NotContains(t, singleton, "blockProducerPools")

	config := map[string]any{"blockProducer": false}
	pools := []string{
		"pool1", "pool2", "pool3", "pool4", "pool5",
		"pool6", "pool7", "pool8", "pool9", "pool10",
	}
	configureLiveDingoPools(config, cardanoDirectory, pools)

	require.Equal(t, true, config["blockProducer"])
	require.NotContains(t, config, "shelleyVrfKey")
	require.NotContains(t, config, "shelleyKesKey")
	require.NotContains(t, config, "shelleyOperationalCertificate")
	want := make([]map[string]any, len(pools))
	for i, pool := range pools {
		want[i] = livePoolKeyConfiguration(cardanoDirectory, pool)
	}
	require.Equal(t, want, config["blockProducerPools"])
}

func liveIOProfileArtifactNode(
	id int,
	producers []string,
	pools ...int,
) liveIOProfileTopologyFixtureNode {
	return liveIOProfileArtifactNodeAt(id, "loopback", producers, pools...)
}

func liveIOProfileArtifactNodeAt(
	id int,
	region string,
	producers []string,
	pools ...int,
) liveIOProfileTopologyFixtureNode {
	pool, stakePool := 1, true
	if len(pools) != 0 {
		pool = pools[0]
	}
	return liveIOProfileTopologyFixtureNode{
		Name: "node-" + strconv.Itoa(id), NodeID: id, Region: region,
		Producers: producers, Org: "IOHK", Pools: &pool, StakePool: &stakePool,
	}
}

type liveIOProfileTopologyFixture struct {
	CoreNodes  []liveIOProfileTopologyFixtureNode `json:"coreNodes"`
	RelayNodes []liveIOProfileTopologyFixtureNode `json:"relayNodes"`
}

type liveIOProfileTopologyFixtureNode struct {
	Name      string   `json:"name"`
	NodeID    int      `json:"nodeId"`
	Region    string   `json:"region"`
	Producers []string `json:"producers"`
	Org       string   `json:"org"`
	Pools     *int     `json:"pools"`
	StakePool *bool    `json:"stakePool"`
}

func liveIOProfileFixture(
	t *testing.T,
	topology experiment.IOProfileTopology,
	artifact liveIOProfileTopologyFixture,
) *experiment.IOProfileResolution {
	t.Helper()
	if artifact.RelayNodes == nil {
		artifact.RelayNodes = []liveIOProfileTopologyFixtureNode{}
	}
	data, err := json.Marshal(artifact)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "topology.json")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	return &experiment.IOProfileResolution{
		Generator:     liveIOProfileGenerator(),
		ReferenceNode: liveIOProfileReferenceNode(),
		Topology:      topology,
		Inputs: map[string]experiment.IOProfileInput{"topology": {
			Disposition: "artifact", Path: path, SHA256: digest,
		}},
	}
}

func TestLiveIOProfileDrivesValueGeneratorInputs(t *testing.T) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
		Generator:     liveIOProfileGenerator(),
		ReferenceNode: liveIOProfileReferenceNode(),
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: int64(time.Second), EpochLength: 600,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 3,
			StakeDelegators: 1,
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs: 1, GeneratorDurationNS: int64(time.Minute),
		},
	}
	plan, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.NoError(t, err)
	require.Equal(t, 15.0, plan.TransactionsPerSecond)
	require.EqualValues(t, 900, plan.TransactionCount)
	require.EqualValues(t, 1_000_000, *plan.TransactionFeeLovelace)
	require.EqualValues(t, 10_000_000, plan.MinimumUTxOLovelace)
	require.EqualValues(t, 2, *plan.InputsPerTx)
	require.EqualValues(t, 2, *plan.OutputsPerTx)
	require.EqualValues(t, 100, *plan.AddTxSize)
	require.EqualValues(t, 1_000_000, *plan.TransactionTTL)

	conflicts := map[string]func(*liveDevnetBenchmark){
		"rate":  func(p *liveDevnetBenchmark) { p.TransactionsPerSecond = 12 },
		"count": func(p *liveDevnetBenchmark) { p.TransactionCount = 1 },
		"fee": func(p *liveDevnetBenchmark) {
			p.TransactionFeeLovelace = new(uint64(2))
		},
		"minimum UTxO": func(p *liveDevnetBenchmark) { p.MinimumUTxOLovelace = 2 },
		"inputs":       func(p *liveDevnetBenchmark) { p.InputsPerTx = new(uint64(1)) },
		"outputs":      func(p *liveDevnetBenchmark) { p.OutputsPerTx = new(uint64(1)) },
		"padding":      func(p *liveDevnetBenchmark) { p.AddTxSize = new(uint64(1)) },
		"TTL":          func(p *liveDevnetBenchmark) { p.TransactionTTL = new(uint64(1)) },
	}
	for name, conflict := range conflicts {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			candidate := liveDevnetBenchmark{IOProfile: profile}
			conflict(&candidate)
			_, err := candidate.applyIOProfile()
			require.ErrorContains(t, err, "differs from the IO profile")
		})
	}
}

func TestLiveIOProfileRejectsUnsupportedValueGeneratorWorkloads(t *testing.T) {
	t.Parallel()
	base := func() *experiment.IOProfileResolution {
		return &experiment.IOProfileResolution{
			Generator:     liveIOProfileGenerator(),
			ReferenceNode: liveIOProfileReferenceNode(),
			Genesis: experiment.IOProfileGenesis{
				SlotDurationNS: int64(time.Second), EpochLength: 600,
				ActiveSlotsCoefficient: "1/20", SecurityParameter: 3,
				StakeDelegators: 1,
			},
			Lifecycle: experiment.IOProfileLifecycle{
				GeneratorEpochs: 1, GeneratorDurationNS: int64(time.Minute),
			},
		}
	}

	for _, plutusType := range []string{
		"LimitSaturationLoop",
		"LimitTxPerBlock_8",
		"LimitTxPerBlock_4",
	} {
		profile := base()
		profile.Generator.InputsPerTx = 1
		profile.Plutus = &experiment.IOProfilePlutus{
			Type: plutusType, Script: "Loop",
			Redeemer:              json.RawMessage(`{"int":1000000}`),
			TransactionsPerSecond: profile.Generator.TransactionsPerSecond,
			TransactionCount:      profile.Generator.TransactionCount,
			InputsPerTx:           profile.Generator.InputsPerTx,
			OutputsPerTx:          profile.Generator.OutputsPerTx,
			FeeLovelace:           profile.Generator.FeeLovelace,
		}
		_, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
		require.NoError(t, err)
	}

	profile := base()
	profile.Plutus = &experiment.IOProfilePlutus{Type: "BenchCustomCall"}
	_, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.ErrorContains(t, err, "unsupported high-level generator shape")

	profile = base()
	profile.Generator.TransactionsPerSecond = "1/3"
	_, err = (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.ErrorContains(t, err, "rate cannot be represented")

	profile = base()
	profile.Generator.MinimumUTxOLovelace = 0
	_, err = (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.ErrorContains(t, err, "workload cannot be executed")

}

func TestLivePlutusRedeemerUsesResolvedChecksummedInput(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	redeemerPath := filepath.Join(directory, "redeemer.json")
	require.NoError(t, os.WriteFile(
		redeemerPath,
		[]byte(`{"constructor":0,"fields":[{"int":1000000}]}`),
		0o600,
	))
	profile := &experiment.IOProfileResolution{
		Plutus: &experiment.IOProfilePlutus{Redeemer: json.RawMessage(
			`{"constructor":0,"fields":[{"int":1000000}]}`,
		)},
		Inputs: map[string]experiment.IOProfileInput{
			"generator": {
				Disposition: "artifact",
				Path:        filepath.Join(directory, "generator.json"),
			},
			"plutus-redeemer": {
				Disposition: "artifact", Path: redeemerPath,
			},
		},
	}
	got, err := livePlutusRedeemerInput(profile)
	require.NoError(t, err)
	require.Equal(t, redeemerPath, got)

	require.NoError(t, os.WriteFile(redeemerPath, []byte(`{"int":1}`), 0o600))
	_, err = livePlutusRedeemerInput(profile)
	require.ErrorContains(t, err, "differs from the resolved profile")
}

func TestLiveIOProfileRejectsConflictingExecutionInputs(t *testing.T) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
		Generator:     liveIOProfileGenerator(),
		ReferenceNode: liveIOProfileReferenceNode(),
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS:         int64(time.Second),
			EpochLength:            600,
			ActiveSlotsCoefficient: "1/20",
			SecurityParameter:      3,
			StakeDelegators:        1,
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs:     1,
			GeneratorDurationNS: int64(time.Minute),
		},
	}
	for _, change := range []func(*liveDevnetBenchmark){
		func(p *liveDevnetBenchmark) { p.MeasurementNS = int64(2 * time.Minute) },
		func(p *liveDevnetBenchmark) { p.StuffedUTxO = 1 },
		func(p *liveDevnetBenchmark) { p.StakeDelegators = new(uint64(2)) },
		func(p *liveDevnetBenchmark) { p.ActiveSlotsCoefficient = new(float64(0.1)) },
		func(p *liveDevnetBenchmark) { p.InitCooldownSeconds = new(float64(1)) },
	} {
		plan := liveDevnetBenchmark{IOProfile: profile}
		change(&plan)
		_, err := plan.applyIOProfile()
		require.Error(t, err)
	}
}

func TestLiveIOProfileBindsReferenceSnapshotSchedule(t *testing.T) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
		Generator:     liveIOProfileGenerator(),
		ReferenceNode: liveIOProfileReferenceNode(),
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: int64(time.Second), EpochLength: 600,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 3,
			StakeDelegators: 1,
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs: 1, GeneratorDurationNS: int64(time.Minute),
		},
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"dingo": {
				SnapshotPolicy:        experiment.IOProfileSnapshotsScheduled,
				SnapshotIntervalSlots: 4230,
				SnapshotOffsetSlots:   1000,
				SnapshotRetention:     2,
			},
		},
	}
	plan, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.NoError(t, err)
	require.Equal(t, &liveReferenceSnapshotPolicy{
		IntervalSlots: 4230, OffsetSlots: 1000, Keep: 2,
	}, plan.ReferenceSnapshots)

	plan.ReferenceSnapshots.IntervalSlots++
	_, err = plan.applyIOProfile()
	require.ErrorContains(t, err, "differs from the IO profile")
}

func TestLiveIOProfileAcceptsSlotTermination(t *testing.T) {
	t.Parallel()
	base := func() *experiment.IOProfileResolution {
		return &experiment.IOProfileResolution{
			Generator:     liveIOProfileGenerator(),
			ReferenceNode: liveIOProfileReferenceNode(),
			Genesis: experiment.IOProfileGenesis{
				SlotDurationNS:         int64(time.Second),
				EpochLength:            600,
				ActiveSlotsCoefficient: "1/20",
				SecurityParameter:      3,
				StakeDelegators:        1,
			},
			Lifecycle: experiment.IOProfileLifecycle{
				GeneratorEpochs:     1,
				GeneratorDurationNS: int64(time.Minute),
			},
		}
	}

	slot := uint64(90)
	shutdown := int64(90 * time.Second)
	profile := base()
	profile.Lifecycle.ShutdownOnSlotSynced = &slot
	profile.Lifecycle.ShutdownTimeNS = &shutdown
	plan, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.NoError(t, err)
	require.NotNil(t, plan.Termination)
	require.Equal(t, slot, *plan.Termination.SlotSynced)
	require.Nil(t, plan.Termination.BlockSynced)
	require.False(t, plan.PrelaunchGenerator)
}

func TestLiveIOProfilePrelaunchesEqualSlotTermination(
	t *testing.T,
) {
	t.Parallel()
	slot := uint64(60)
	shutdown := int64(time.Minute)
	makeProfile := func(name string, offset time.Duration) *experiment.IOProfileResolution {
		return &experiment.IOProfileResolution{
			Name:          name,
			Generator:     liveIOProfileGenerator(),
			ReferenceNode: liveIOProfileReferenceNode(),
			Genesis: experiment.IOProfileGenesis{
				SlotDurationNS:         int64(time.Second),
				EpochLength:            600,
				ActiveSlotsCoefficient: "1/20",
				SecurityParameter:      3,
				StakeDelegators:        1,
				FutureOffsetNS:         int64(offset),
			},
			Lifecycle: experiment.IOProfileLifecycle{
				GeneratorEpochs:      1,
				GeneratorDurationNS:  int64(time.Minute),
				ShutdownOnSlotSynced: &slot,
				ShutdownTimeNS:       &shutdown,
			},
		}
	}
	for name, offset := range map[string]time.Duration{
		"forge-stress-notracer":     226 * time.Second,
		"forge-stress-pre-notracer": 100 * time.Second,
	} {
		profile := makeProfile(name, offset)
		plan, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
		require.NoError(t, err)
		require.True(t, plan.PrelaunchGenerator)
	}
	profile := makeProfile("zero-offset", 0)
	profile.Genesis.FutureOffsetNS = 0
	_, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.EqualError(
		t,
		err,
		"IO profile equal slot shutdown requires a positive generator prelaunch interval",
	)
}

func TestLiveIOProfileAcceptsOwnedBlockTermination(t *testing.T) {
	t.Parallel()
	block := uint64(1)
	profile := &experiment.IOProfileResolution{
		Generator:     liveIOProfileGenerator(),
		ReferenceNode: liveIOProfileReferenceNode(),
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS:         int64(time.Second),
			EpochLength:            600,
			ActiveSlotsCoefficient: "1/20",
			SecurityParameter:      3,
			StakeDelegators:        1,
			FutureOffsetNS:         int64(40 * time.Second),
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs:       1,
			GeneratorDurationNS:   int64(time.Minute),
			ShutdownOnBlockSynced: &block,
		},
	}
	plan, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.NoError(t, err)
	require.NotNil(t, plan.Termination)
	require.Equal(t, block, *plan.Termination.BlockSynced)
	require.True(t, plan.PrelaunchGenerator)

	profile.Genesis.FutureOffsetNS = 0
	_, err = (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.ErrorContains(t, err, "requires a positive generator prelaunch interval")
}

func TestLiveIOProfileRejectsContradictoryTermination(t *testing.T) {
	t.Parallel()
	slot := uint64(90)
	block := uint64(8)
	shutdown := int64(91 * time.Second)
	profile := &experiment.IOProfileResolution{
		Generator:     liveIOProfileGenerator(),
		ReferenceNode: liveIOProfileReferenceNode(),
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS:         int64(time.Second),
			EpochLength:            600,
			ActiveSlotsCoefficient: "1/20",
			SecurityParameter:      3,
			StakeDelegators:        1,
		},
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs:       1,
			GeneratorDurationNS:   int64(time.Minute),
			ShutdownOnSlotSynced:  &slot,
			ShutdownOnBlockSynced: &block,
			ShutdownTimeNS:        &shutdown,
		},
	}
	_, err := (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.ErrorContains(t, err, "multiple node shutdown targets")

	profile.Lifecycle.ShutdownOnBlockSynced = nil
	_, err = (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.ErrorContains(t, err, "contradicts its selected-chain target")

	profile.Lifecycle.ShutdownOnSlotSynced = nil
	_, err = (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.ErrorContains(t, err, "lacks a selected-chain target")
}

func TestLiveIOProfileObserverCapacityCountsMeasuredProcesses(t *testing.T) {
	t.Parallel()

	filterInput := func(t *testing.T, threshold uint64) experiment.IOProfileInput {
		t.Helper()
		path := filepath.Join(t.TempDir(), "filters.json")
		raw := []byte(fmt.Sprintf(
			`[{"tag":"CBlock","contents":{"tag":"BMinimumAdoptions","contents":%d}}]`,
			threshold,
		))
		require.NoError(t, os.WriteFile(path, raw, 0o600))
		digest, err := experiment.FileSHA256(path)
		require.NoError(t, err)
		return experiment.IOProfileInput{
			Disposition: "artifact",
			Path:        path,
			SHA256:      digest,
		}
	}
	dense := &experiment.IOProfileResolution{Inputs: map[string]experiment.IOProfileInput{
		"filters": filterInput(t, 9),
	}}
	denseNodes := liveBenchmarkNodes{
		{
			Name: "dingo", Eligible: true,
			Pools: []string{
				"pool1", "pool2", "pool3", "pool4", "pool5",
				"pool6", "pool7", "pool8", "pool9", "pool10",
			},
		},
		{Name: "reference-verifier"},
	}
	require.ErrorContains(
		t,
		validateLiveIOProfileObserverCapacity(dense, denseNodes),
		"threshold 9 exceeds 0 possible non-forging observers",
	)

	threeHosts := &experiment.IOProfileResolution{Inputs: map[string]experiment.IOProfileInput{
		"filters": filterInput(t, 2),
	}}
	require.NoError(t, validateLiveIOProfileObserverCapacity(
		threeHosts,
		liveBenchmarkNodes{
			{Name: "dingo", Eligible: true},
			{Name: "dingo-2", Eligible: true},
			{Name: "dingo-3", Eligible: true},
			{Name: "reference-verifier"},
		},
	))
}
