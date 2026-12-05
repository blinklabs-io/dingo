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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/test/devnet"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

type liveIdlePreparationCase struct {
	name                   string
	slotDurationNS         int64
	epochLength            uint64
	activeSlotsCoefficient string
	securityParameter      uint64
	futureOffsetNS         int64
	measurementNS          int64
	snapshotIntervalSlots  uint64
}

func TestPrepareLiveDevnetPreservesPinnedIdleComposition(t *testing.T) {
	for _, test := range []liveIdlePreparationCase{
		{
			name: "devops", slotDurationNS: 200_000_000,
			epochLength: 1000, activeSlotsCoefficient: "1/10",
			securityParameter: 10, futureOffsetNS: 50_000_000_000,
			measurementNS:         600_000_000_000,
			snapshotIntervalSlots: 21150,
		},
		{
			name: "idle", slotDurationNS: int64(time.Second),
			epochLength: 600, activeSlotsCoefficient: "1/20",
			securityParameter: 3, futureOffsetNS: 40_000_000_000,
			measurementNS:         1_800_000_000_000,
			snapshotIntervalSlots: 4230,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			plan := liveIdlePreparationPlan(t, test)
			profile := plan.IOProfile
			directory := plan.Directory
			trial, err := prepareLiveDevnet(context.Background(), plan)
			require.NoError(t, err)
			releasePreparedTracerLease(t, trial)

			require.Equal(t, test.measurementNS, trial.MeasurementNS)
			require.Equal(t, "idle", trial.Workload)
			require.Nil(t, trial.Generator)
			require.Nil(t, trial.GeneratorPrelaunch)
			require.Nil(t, trial.Termination)
			require.Nil(t, trial.GeneratedGenesisBaseline)
			require.NotNil(t, trial.IOProfile)
			require.Equal(t, experiment.IOProfileInput{
				Disposition: "not-applicable",
				Reason:      "idle scenario has no transaction generator",
			}, trial.IOProfile.Inputs["generator"])
			profileInputs := map[string]string{
				profile.Inputs["resolved-profile"].Path: profile.Inputs["resolved-profile"].SHA256,
				profile.Inputs["topology"].Path:         profile.Inputs["topology"].SHA256,
			}

			owners := []string{
				"reference", "reference-2", "reference-3",
				"reference-4", "reference-5", "reference-6",
			}
			require.Len(t, trial.Nodes, len(owners))
			for i, node := range trial.Nodes {
				require.Equal(t, owners[i], node.Process.Name)
				require.True(t, node.Eligible)
				require.NotNil(t, node.Outcomes)
				require.Equal(t, devnet.OutcomeExpectation{}, *node.Outcomes)
				require.NotContains(t, node.Process.Name, "generator")
				require.NotContains(t, node.Process.Arguments, "generator.json")
				require.Equal(
					t,
					"TRACE_DISPATCHER_LOGGING_HOSTNAME="+owners[i],
					node.Process.Environment[len(node.Process.Environment)-1],
				)
				require.NotNil(t, node.ReferenceTxConfiguration)
				require.True(t, node.ReferenceTxConfiguration.TraceForwarding)
				var nodeConfig map[string]any
				require.NoError(t, json.Unmarshal(
					node.ReferenceTxConfiguration.JSON,
					&nodeConfig,
				))
				require.Equal(t, owners[i], nodeConfig["TraceOptionNodeName"])
				require.Equal(t, true, nodeConfig["UseTraceDispatcher"])
				require.Equal(t, map[string]any{"queueSize": float64(192)}, nodeConfig["TraceOptionForwarder"])
				socket := filepath.Join(
					directory,
					"reference-tracer",
					"tracer.socket",
				)
				require.True(t, slices.Contains(node.Process.Arguments, socket))
				for path, digest := range profileInputs {
					require.Equal(t, digest, node.Process.InputFiles[path])
				}
			}

			require.NotNil(t, trial.ReferenceTracer)
			tracer := trial.ReferenceTracer
			require.Equal(t, owners, tracer.ExpectedLogDirectories)
			require.NotContains(t, tracer.ExpectedLogDirectories, "TxGenerator")
			require.Equal(t, experiment.IOProfileTracer{}, tracer.Tracer)
			require.Equal(t, profileInputs, tracer.ProfileInputs)
			for path, digest := range profileInputs {
				require.Equal(t, digest, tracer.Process.InputFiles[path])
			}
			require.NotZero(t, tracer.EKGPort)
			require.NotZero(t, tracer.PrometheusPort)
			require.NotEqual(t, tracer.EKGPort, tracer.PrometheusPort)
			require.Zero(t, tracer.TimeseriesPort)
			require.Equal(t, []string{"--config", tracer.Configuration.Path}, tracer.Process.Arguments)

			raw, err := os.ReadFile(tracer.Configuration.Path)
			require.NoError(t, err)
			var config map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &config))
			require.JSONEq(t, "null", string(config["resourceFreq"]))
			_, hasTimeseries := config["hasTimeseries"]
			require.False(t, hasTimeseries)
			require.JSONEq(t, fmt.Sprintf(
				`{"epHost":"127.0.0.1","epPort":%d}`,
				tracer.EKGPort,
			), string(config["hasEKG"]))
			require.JSONEq(t, fmt.Sprintf(
				`{"epHost":"127.0.0.1","epPort":%d}`,
				tracer.PrometheusPort,
			), string(config["hasPrometheus"]))
			require.JSONEq(t, `{"tag":"AcceptAt","contents":"tracer.socket"}`, string(config["network"]))

			_, err = os.Stat(filepath.Join(directory, "generator.json"))
			require.ErrorIs(t, err, os.ErrNotExist)
			experimentRaw, err := os.ReadFile(filepath.Join(directory, "experiment.json"))
			require.NoError(t, err)
			require.NotContains(t, string(experimentRaw), `"tx-generator"`)
			require.NotContains(t, string(experimentRaw), `"TxGenerator"`)
			require.NotContains(t, string(experimentRaw), `generator.json`)
		})
	}
}

func TestPrepareLiveDevnetPreflightsExternalProfileInputs(t *testing.T) {
	test := liveIdlePreparationCase{
		name: "idle", slotDurationNS: int64(time.Second), epochLength: 600,
		activeSlotsCoefficient: "1/20", securityParameter: 3,
		futureOffsetNS: 40_000_000_000, measurementNS: 1_800_000_000_000,
		snapshotIntervalSlots: 4230,
	}
	assertNoOutput := func(t *testing.T, plan liveDevnetBenchmark, contains string) {
		t.Helper()
		_, err := prepareLiveDevnet(context.Background(), plan)
		require.ErrorContains(t, err, contains)
		_, statErr := os.Stat(plan.Directory)
		require.ErrorIs(t, statErr, os.ErrNotExist)
	}

	t.Run("missing artifact", func(t *testing.T) {
		plan := liveIdlePreparationPlan(t, test)
		require.NoError(t, os.Remove(plan.IOProfile.Inputs["topology"].Path))
		assertNoOutput(t, plan, "topology")
	})

	t.Run("changed artifact", func(t *testing.T) {
		plan := liveIdlePreparationPlan(t, test)
		path := plan.IOProfile.Inputs["resolved-profile"].Path
		require.NoError(t, os.WriteFile(path, []byte("changed\n"), 0o600))
		assertNoOutput(t, plan, "digest mismatch")
	})

	t.Run("incomplete declarations", func(t *testing.T) {
		plan := liveIdlePreparationPlan(t, test)
		delete(plan.IOProfile.Inputs, "filters")
		assertNoOutput(t, plan, "lacks filters applicability")
	})

	t.Run("relative artifact", func(t *testing.T) {
		plan := liveIdlePreparationPlan(t, test)
		plan.IOProfile.Inputs["genesis"] = experiment.IOProfileInput{
			Disposition: "artifact", Path: "genesis.json",
			SHA256: strings.Repeat("0", 64),
		}
		assertNoOutput(t, plan, "absolute canonical artifact identity")
	})

	t.Run("symlink artifact", func(t *testing.T) {
		plan := liveIdlePreparationPlan(t, test)
		target := plan.IOProfile.Inputs["resolved-profile"]
		link := filepath.Join(t.TempDir(), "resolved-profile.json")
		require.NoError(t, os.Symlink(target.Path, link))
		plan.IOProfile.Inputs["genesis"] = experiment.IOProfileInput{
			Disposition: "artifact", Path: link, SHA256: target.SHA256,
		}
		assertNoOutput(t, plan, "path is not canonical")
	})

	for name, artifactPath := range map[string]func(liveDevnetBenchmark) string{
		"equal to output": func(plan liveDevnetBenchmark) string {
			return plan.Directory
		},
		"beneath output with generated digest": func(plan liveDevnetBenchmark) string {
			return filepath.Join(plan.Directory, "cardano", "alonzo-genesis.json")
		},
	} {
		t.Run(name, func(t *testing.T) {
			plan := liveIdlePreparationPlan(t, test)
			raw, err := cardano.EmbeddedConfigFS.ReadFile("devnet/alonzo-genesis.json")
			require.NoError(t, err)
			digest := sha256.Sum256(raw)
			plan.IOProfile.Inputs["genesis"] = experiment.IOProfileInput{
				Disposition: "artifact", Path: artifactPath(plan),
				SHA256: hex.EncodeToString(digest[:]),
			}
			assertNoOutput(t, plan, "inside the trial output tree")
		})
	}

	for name, testCase := range map[string]struct {
		mutate   func(*experiment.IOProfileResolution)
		contains string
	}{
		"EnableP2P drift": {
			mutate: func(profile *experiment.IOProfileResolution) {
				profile.EnableP2P = false
			},
			contains: "EnableP2P differs",
		},
		"genesis geometry drift": {
			mutate: func(profile *experiment.IOProfileResolution) {
				profile.Genesis.EpochLength++
			},
			contains: "genesis geometry differs",
		},
		"node settings drift": {
			mutate: func(profile *experiment.IOProfileResolution) {
				settings := profile.NodeSettings["reference"]
				settings.SnapshotIntervalSlots++
				profile.NodeSettings["reference"] = settings
			},
			contains: "snapshot policy",
		},
		"idle generator disposition drift": {
			mutate: func(profile *experiment.IOProfileResolution) {
				artifact := profile.Inputs["resolved-profile"]
				profile.Inputs["generator"] = artifact
			},
			contains: "generator input to be not applicable",
		},
	} {
		t.Run(name, func(t *testing.T) {
			plan := liveIdlePreparationPlan(t, test)
			testCase.mutate(plan.IOProfile)
			assertNoOutput(t, plan, testCase.contains)
		})
	}
}

func TestMergeLiveInputDigestsRejectsCollisionsWithoutMutation(t *testing.T) {
	destination := map[string]string{"/input/one": "one"}
	err := mergeLiveInputDigests(destination, map[string]string{
		"/input/one": "one",
		"/input/two": "two",
	})
	require.ErrorContains(t, err, "collision")
	require.Equal(t, map[string]string{"/input/one": "one"}, destination)
}

func TestPreparedIdleRequiresProfileInputsFromEachManagedOwner(t *testing.T) {
	test := liveIdlePreparationCase{
		name: "idle", slotDurationNS: int64(time.Second), epochLength: 600,
		activeSlotsCoefficient: "1/20", securityParameter: 3,
		futureOffsetNS: 40_000_000_000, measurementNS: 1_800_000_000_000,
		snapshotIntervalSlots: 4230,
	}
	trial, err := prepareLiveDevnet(
		context.Background(),
		liveIdlePreparationPlan(t, test),
	)
	require.NoError(t, err)
	releasePreparedTracerLease(t, trial)
	require.NotNil(t, trial.ReferenceTracer)
	path := trial.IOProfile.Inputs["topology"].Path

	t.Run("single node", func(t *testing.T) {
		candidate := trial
		candidate.Nodes = slices.Clone(trial.Nodes)
		candidate.Nodes[0].Process.InputFiles = maps.Clone(
			trial.Nodes[0].Process.InputFiles,
		)
		delete(candidate.Nodes[0].Process.InputFiles, path)
		require.ErrorContains(
			t,
			candidate.Validate(),
			"managed node reference lacks exact IO profile input",
		)
	})

	t.Run("tracer profile declaration", func(t *testing.T) {
		candidate := trial
		tracer := *trial.ReferenceTracer
		tracer.ProfileInputs = maps.Clone(trial.ReferenceTracer.ProfileInputs)
		tracer.Process.InputFiles = maps.Clone(
			trial.ReferenceTracer.Process.InputFiles,
		)
		delete(tracer.ProfileInputs, path)
		delete(tracer.Process.InputFiles, path)
		candidate.ReferenceTracer = &tracer
		require.ErrorContains(
			t,
			candidate.Validate(),
			"tracer profile inputs differ",
		)
	})

	t.Run("tracer process", func(t *testing.T) {
		candidate := trial
		tracer := *trial.ReferenceTracer
		tracer.Process.InputFiles = maps.Clone(
			trial.ReferenceTracer.Process.InputFiles,
		)
		delete(tracer.Process.InputFiles, path)
		candidate.ReferenceTracer = &tracer
		require.ErrorContains(t, candidate.Validate(), "process differs")
	})
}

func liveIdlePreparationPlan(
	t *testing.T,
	test liveIdlePreparationCase,
) liveDevnetBenchmark {
	t.Helper()
	profile := liveIdlePreparationProfile(t, test)
	binary := liveIdlePreparationBinary(t, test)
	metricsHelp := filepath.Join(t.TempDir(), "metrics-help.json")
	require.NoError(t, os.WriteFile(metricsHelp, []byte("{}\n"), 0o600))
	metricsDigest, err := experiment.FileSHA256(metricsHelp)
	require.NoError(t, err)
	return liveDevnetBenchmark{
		Workers: 1, Producer: "reference",
		Directory: filepath.Join(t.TempDir(), "trial"),
		Reference: binary, CLI: binary, Tracer: binary,
		TracerMetricsHelp: liveBenchmarkBinary{
			Path: metricsHelp, SHA256: metricsDigest,
		},
		ReadinessNS: int64(10 * time.Second),
		DrainNS:     int64(time.Second), StabilityBlocks: 1,
		IOProfile: profile,
		MeasuredCluster: &liveMeasuredCluster{
			Implementation: "reference", Nodes: 6,
		},
	}
}

func releasePreparedTracerLease(t *testing.T, trial devnet.NetworkExperiment) {
	t.Helper()
	trial.Version = 0
	err := devnet.RunNetworkExperiment(t, context.Background(), trial)
	require.Error(t, err)
}

func liveIdlePreparationProfile(
	t *testing.T,
	test liveIdlePreparationCase,
) *experiment.IOProfileResolution {
	t.Helper()
	root := t.TempDir()
	topologyPath := filepath.Join(root, "topology.json")
	topology := liveIOProfileTopologyFixture{
		CoreNodes:  make([]liveIOProfileTopologyFixtureNode, 6),
		RelayNodes: []liveIOProfileTopologyFixtureNode{},
	}
	for i := range topology.CoreNodes {
		topology.CoreNodes[i] = liveIOProfileArtifactNode(
			i,
			[]string{"node-" + strconv.Itoa((i+1)%len(topology.CoreNodes))},
		)
	}
	topologyRaw, err := json.Marshal(topology)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(topologyPath, topologyRaw, 0o600))
	topologyDigest, err := experiment.FileSHA256(topologyPath)
	require.NoError(t, err)

	coefficient, err := strconv.ParseFloat(strings.TrimPrefix(
		test.activeSlotsCoefficient,
		"1/",
	), 64)
	require.NoError(t, err)
	coefficient = 1 / coefficient
	resolved := map[string]any{
		"name": test.name, "scenario": "idle", "cluster": nil,
		"composition": map[string]any{
			"locations": []string{"loopback"}, "n_bft_hosts": 0,
			"n_singular_hosts": 6, "n_dense_hosts": 0,
			"dense_pool_density": 1, "with_proxy": false,
			"with_explorer": false, "topology": "uni-circle",
			"n_hosts": 6, "n_pools": 6, "n_singular_pools": 6,
			"n_dense_pools": 0, "n_pool_hosts": 6,
		},
		"genesis": map[string]any{
			"slot_duration":      float64(test.slotDurationNS) / float64(time.Second),
			"epoch_length":       test.epochLength,
			"active_slots_coeff": coefficient,
			"parameter_k":        test.securityParameter,
			"utxo_keys":          1,
			"per_pool_balance":   1_000_000_000_000_000,
			"pool_coin":          1_000_000_000_000_000,
			"funds_balance":      10_000_000_000_000,
			"utxo":               0,
			"dreps":              0,
		},
		"derived": map[string]any{
			"delegators_effective": 6, "utxo_stuffed": 0,
			"supply_delegated":      6_000_000_000_000_000,
			"supply_total":          6_010_000_000_000_000,
			"genesis_future_offset": test.futureOffsetNS / int64(time.Second),
			"generator_duration":    test.measurementNS / int64(time.Second),
			"shutdown_time":         nil,
		},
		"generator": map[string]any{
			"epochs": 3, "init_cooldown": 5, "tps": 12,
			"inputs_per_tx": 2, "outputs_per_tx": 2,
			"tx_fee":      1_000_000,
			"tx_count":    test.measurementNS / int64(time.Second) * 12,
			"add_tx_size": 100,
			"plutus":      map[string]any{"script": nil, "type": nil},
		},
		"tracer": map[string]any{
			"ekg": false, "withresources": false, "timeseries": false,
		},
		"workloads": []any{},
		"node": map[string]any{
			"utxo_lsmt": false, "ssd_directory": nil, "tracer": true,
			"tracing_backend":    "trace-dispatcher",
			"rts_flags_override": []any{}, "heap_limit": nil,
			"shutdown_on_slot_synced":  nil,
			"shutdown_on_block_synced": nil,
			"verbatim":                 map[string]any{"EnableP2P": true},
		},
	}
	resolvedPath := filepath.Join(root, "resolved-profile.json")
	resolvedRaw, err := json.Marshal(resolved)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(resolvedPath, resolvedRaw, 0o600))
	resolvedDigest, err := experiment.FileSHA256(resolvedPath)
	require.NoError(t, err)

	inputs := map[string]experiment.IOProfileInput{}
	for _, name := range []string{
		"resolved-profile", "genesis", "protocol-parameters", "topology",
		"dataset", "generator", "filters", "snapshot-policy",
		"node-configuration",
	} {
		inputs[name] = experiment.IOProfileInput{
			Disposition: "not-applicable",
			Reason:      "idle preparation does not consume this standalone input",
		}
	}
	inputs["resolved-profile"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: resolvedPath, SHA256: resolvedDigest,
	}
	inputs["topology"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: topologyPath, SHA256: topologyDigest,
	}
	inputs["generator"] = experiment.IOProfileInput{
		Disposition: "not-applicable",
		Reason:      "idle scenario has no transaction generator",
	}
	delay := int64(0)
	settings := make(map[string]experiment.IOProfileNodeSettings, 6)
	for i := range 6 {
		name := "reference"
		if i != 0 {
			name += "-" + strconv.Itoa(i+1)
		}
		settings[name] = experiment.IOProfileNodeSettings{
			TransactionSubmissionStartupNS: &delay,
			StorageBackend:                 "immutable-db",
			RuntimeOptions:                 []string{},
			TracingMode:                    "structured",
			SnapshotPolicy:                 experiment.IOProfileSnapshotsScheduled,
			SnapshotIntervalSlots:          test.snapshotIntervalSlots,
			SnapshotOffsetSlots:            1000,
			SnapshotRetention:              2,
		}
	}
	return &experiment.IOProfileResolution{
		SourceRevision: experiment.IOProfileSourceRevision,
		Name:           test.name, Family: "profilesIdle", Scenario: "idle",
		EnableP2P:          true,
		PopulationIdentity: experiment.IOProfilePopulationDefined,
		MeasurementNS:      test.measurementNS,
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: test.slotDurationNS, EpochLength: test.epochLength,
			ActiveSlotsCoefficient: test.activeSlotsCoefficient,
			SecurityParameter:      test.securityParameter,
			UTxOKeys:               1,
			PerPoolBalance:         1_000_000_000_000_000,
			DelegatedSupply:        6_000_000_000_000_000,
			FundsBalance:           10_000_000_000_000,
			TotalSupply:            6_010_000_000_000_000,
			StakeDelegators:        6,
			FutureOffsetNS:         test.futureOffsetNS,
		},
		Topology: experiment.IOProfileTopology{
			Locations: []string{"loopback"}, Kind: "uni-circle", Hosts: 6,
			PoolHosts: 6, SingularHosts: 6, DensePoolDensity: 1,
			Pools: 6, SingularPools: 6,
		},
		Inputs: inputs,
		ArtifactRevisions: map[string]string{
			"cardano-node": experiment.IOProfileSourceRevision,
		},
		Tracer: &experiment.IOProfileTracer{}, Workloads: []experiment.IOProfileWorkload{},
		ReferenceNode: experiment.IOProfileReferenceNode{
			TraceForwarding: true, TracingBackend: "trace-dispatcher",
			RTSFlagsOverride: []string{},
		},
		NodeSettings: settings,
	}
}

func liveIdlePreparationBinary(
	t *testing.T,
	test liveIdlePreparationCase,
) liveBenchmarkBinary {
	t.Helper()
	root := t.TempDir()
	template := filepath.Join(root, "cardano-template")
	require.NoError(t, os.Mkdir(template, 0o700))
	for _, name := range []string{
		"alonzo-genesis.json", "byron-genesis.json", "config.json",
		"conway-genesis.json", "dijkstra-genesis.json",
	} {
		raw, err := cardano.EmbeddedConfigFS.ReadFile("devnet/" + name)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(template, name), raw, 0o600))
	}
	shelleyRaw, err := cardano.EmbeddedConfigFS.ReadFile("devnet/shelley-genesis.json")
	require.NoError(t, err)
	var shelleyGenesis map[string]any
	require.NoError(t, json.Unmarshal(shelleyRaw, &shelleyGenesis))
	shelleyGenesis["slotLength"] = float64(test.slotDurationNS) / float64(time.Second)
	shelleyGenesis["epochLength"] = test.epochLength
	denominator, err := strconv.ParseFloat(strings.TrimPrefix(
		test.activeSlotsCoefficient,
		"1/",
	), 64)
	require.NoError(t, err)
	shelleyGenesis["activeSlotsCoeff"] = 1 / denominator
	shelleyGenesis["securityParam"] = test.securityParameter
	shelleyGenesis["maxLovelaceSupply"] = 6_010_000_000_000_000
	shelleyGenesis["genDelegs"] = map[string]any{}
	staking := shelleyGenesis["staking"].(map[string]any)
	basePools := staking["pools"].(map[string]any)
	var basePool map[string]any
	for _, value := range basePools {
		basePool = value.(map[string]any)
	}
	pools := make(map[string]any, 6)
	stakes := make(map[string]any, 6)
	initialFunds := make(map[string]any, 7)
	for i := 1; i <= 6; i++ {
		poolHash := strings.Repeat(fmt.Sprintf("%02x", 0x10+i), 28)
		stakeHashBytes := bytes.Repeat([]byte{byte(0x20 + i)}, common.AddressHashSize)
		stakeHash := hex.EncodeToString(stakeHashBytes)
		poolRaw, err := json.Marshal(basePool)
		require.NoError(t, err)
		var pool map[string]any
		require.NoError(t, json.Unmarshal(poolRaw, &pool))
		pool["publicKey"] = poolHash
		pool["rewardAccount"].(map[string]any)["credential"] = map[string]any{
			"key hash": stakeHash,
		}
		pools[poolHash] = pool
		stakes[stakeHash] = poolHash
		address, err := common.NewAddressFromParts(
			common.AddressTypeKeyKey,
			common.AddressNetworkTestnet,
			bytes.Repeat([]byte{byte(0x30 + i)}, common.AddressHashSize),
			stakeHashBytes,
		)
		require.NoError(t, err)
		addressBytes, err := address.Bytes()
		require.NoError(t, err)
		initialFunds[hex.EncodeToString(addressBytes)] = 1_000_000_000_000_000
		poolDirectory := filepath.Join(template, "pools-keys", "pool"+strconv.Itoa(i))
		require.NoError(t, os.MkdirAll(poolDirectory, 0o700))
		for _, key := range []string{"kes.skey", "vrf.skey", "opcert.cert"} {
			require.NoError(t, os.WriteFile(filepath.Join(poolDirectory, key), []byte(key+"\n"), 0o600))
		}
	}
	fundsAddress, err := common.NewAddressFromParts(
		common.AddressTypeKeyNone,
		common.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x40}, common.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	fundsAddressBytes, err := fundsAddress.Bytes()
	require.NoError(t, err)
	initialFunds[hex.EncodeToString(fundsAddressBytes)] = 10_000_000_000_000
	shelleyGenesis["initialFunds"] = initialFunds
	staking["pools"] = pools
	staking["stake"] = stakes
	shelleyRaw, err = json.MarshalIndent(shelleyGenesis, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(
		filepath.Join(template, "shelley-genesis.json"),
		append(shelleyRaw, '\n'),
		0o600,
	))
	utxoDirectory := filepath.Join(template, "utxo-keys", "utxo1")
	require.NoError(t, os.MkdirAll(utxoDirectory, 0o700))
	require.NoError(t, os.WriteFile(
		filepath.Join(utxoDirectory, "utxo.vkey"),
		[]byte("verification key fixture\n"),
		0o600,
	))

	executable := filepath.Join(root, "cardano-cli-fixture")
	script := fmt.Sprintf(`#!/bin/sh
set -eu
case "$1" in
latest)
  out=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--out-dir" ]; then
      shift
      out="$1"
    fi
    shift
  done
  mkdir -p "$out"
  cp -R %q/. "$out"/
  ;;
address)
  out=""
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--out-file" ]; then
      shift
      out="$1"
    fi
    shift
  done
  printf '%%s\n' %q > "$out"
  ;;
*)
  exit 64
  ;;
esac
`, template, "60"+strings.Repeat("01", 28))
	require.NoError(t, os.WriteFile(executable, []byte(script), 0o600))
	require.NoError(t, os.Chmod(executable, 0o700))
	digest, err := experiment.FileSHA256(executable)
	require.NoError(t, err)
	return liveBenchmarkBinary{Path: executable, SHA256: digest}
}
