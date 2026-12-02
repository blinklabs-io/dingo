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
	"math"
	"os"
	"path/filepath"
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
	unchanged, err := liveShelleyGenesisSpecification(nil, nil)
	require.NoError(t, err)
	require.Equal(t, original, unchanged)
	coefficient := 0.8
	changed, err := liveShelleyGenesisSpecification(&coefficient, nil)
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
		_, err := liveShelleyGenesisSpecification(&value, nil)
		require.Error(t, err)
	}
	coefficient := 1.0
	_, err := liveShelleyGenesisSpecification(&coefficient, nil)
	require.NoError(t, err)
}

func TestLiveGenesisCoefficientUsesTheNodeEpochSafetyValidation(t *testing.T) {
	t.Parallel()
	for _, coefficient := range []float64{0.2, 0.8} {
		raw, err := liveShelleyGenesisSpecification(&coefficient, nil)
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

func TestLiveIOProfileDrivesGenesisAndLifecycleInputs(t *testing.T) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS:         250_000_000,
			EpochLength:            1200,
			ActiveSlotsCoefficient: "1/20",
			SecurityParameter:      7,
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
	require.EqualValues(t, 60_000_000_000, plan.MeasurementNS)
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
		liveProducerProfile{Pools: 1},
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
	require.Equal(
		t,
		"2026-01-02T03:05:45.25Z",
		flagValue("--start-time"),
	)
}

func TestLiveIOProfileRequiresExactExecutableTopology(t *testing.T) {
	t.Parallel()
	solo := experiment.IOProfileTopology{
		Locations:        []string{"loopback"},
		Kind:             "uni-circle",
		Hosts:            1,
		PoolHosts:        1,
		SingularHosts:    1,
		DensePoolDensity: 1,
		Pools:            1,
		SingularPools:    1,
	}
	for _, implementation := range []string{"dingo", "reference"} {
		producer, err := liveProducerConfiguration(implementation)
		require.NoError(t, err)
		nodes, err := resolveLiveBenchmarkNodes(
			&liveMeasuredCluster{Implementation: implementation, Nodes: 1},
			producer,
		)
		require.NoError(t, err)
		require.NoError(t, validateLiveIOProfileTopology(
			&experiment.IOProfileResolution{Topology: solo},
			nodes,
			producer,
		))
	}

	tests := []struct {
		name     string
		topology experiment.IOProfileTopology
		cluster  liveMeasuredCluster
	}{
		{
			name: "distributed pools",
			topology: experiment.IOProfileTopology{
				Locations:        []string{"loopback"},
				Kind:             "uni-circle",
				Hosts:            2,
				PoolHosts:        2,
				SingularHosts:    2,
				DensePoolDensity: 1,
				Pools:            2,
				SingularPools:    2,
			},
			cluster: liveMeasuredCluster{Implementation: "dingo", Nodes: 2},
		},
		{
			name: "dense pools",
			topology: experiment.IOProfileTopology{
				Locations:        []string{"loopback"},
				Kind:             "uni-circle",
				Hosts:            1,
				PoolHosts:        1,
				DenseHosts:       1,
				DensePoolDensity: 10,
				Pools:            10,
				DensePools:       10,
			},
			cluster: liveMeasuredCluster{Implementation: "dingo", Nodes: 1},
		},
		{
			name: "remote region",
			topology: func() experiment.IOProfileTopology {
				result := solo
				result.Locations = []string{"eu-central-1"}
				return result
			}(),
			cluster: liveMeasuredCluster{Implementation: "dingo", Nodes: 1},
		},
		{
			name: "different network shape",
			topology: func() experiment.IOProfileTopology {
				result := solo
				result.Kind = "torus"
				return result
			}(),
			cluster: liveMeasuredCluster{Implementation: "dingo", Nodes: 1},
		},
	}
	producer, err := liveProducerConfiguration("dingo")
	require.NoError(t, err)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			nodes, err := resolveLiveBenchmarkNodes(&test.cluster, producer)
			require.NoError(t, err)
			err = validateLiveIOProfileTopology(
				&experiment.IOProfileResolution{Topology: test.topology},
				nodes,
				producer,
			)
			require.ErrorContains(t, err, "cannot reproduce")
		})
	}
	nodes, err := resolveLiveBenchmarkNodes(
		&liveMeasuredCluster{Implementation: "dingo", Nodes: 2},
		producer,
	)
	require.NoError(t, err)
	require.ErrorContains(t, validateLiveIOProfileTopology(
		&experiment.IOProfileResolution{Topology: solo},
		nodes,
		producer,
	), "measured cluster differs")
}

func TestLiveIOProfileRejectsConflictingExecutionInputs(t *testing.T) {
	t.Parallel()
	profile := &experiment.IOProfileResolution{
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

func TestLiveIOProfileResolvesSelectedChainTermination(t *testing.T) {
	t.Parallel()
	base := func() *experiment.IOProfileResolution {
		return &experiment.IOProfileResolution{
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

	block := uint64(8)
	profile = base()
	profile.Lifecycle.ShutdownOnBlockSynced = &block
	plan, err = (liveDevnetBenchmark{IOProfile: profile}).applyIOProfile()
	require.NoError(t, err)
	require.Equal(t, block, *plan.Termination.BlockSynced)
	require.Nil(t, plan.Termination.SlotSynced)
}

func TestLiveIOProfileRejectsContradictoryTermination(t *testing.T) {
	t.Parallel()
	slot := uint64(90)
	block := uint64(8)
	shutdown := int64(91 * time.Second)
	profile := &experiment.IOProfileResolution{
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
