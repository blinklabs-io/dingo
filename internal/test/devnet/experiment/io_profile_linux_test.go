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
	"encoding/json"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/stretchr/testify/require"
)

func ioProfileFixture(t *testing.T) (IOProfileResolution, map[string]string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "resolved-profile.json")
	require.NoError(t, os.WriteFile(path, []byte(`{
		"name":"fast-solo",
		"scenario":"fixed-loaded",
		"cluster":null,
		"composition":{
			"locations":["loopback"],
			"n_bft_hosts":0,
			"n_singular_hosts":1,
			"n_dense_hosts":0,
			"dense_pool_density":1,
			"with_proxy":false,
			"with_explorer":false,
			"topology":"uni-circle",
			"n_hosts":1,
			"n_pools":1,
			"n_singular_pools":1,
			"n_dense_pools":0,
			"n_pool_hosts":1
		},
		"genesis":{
			"slot_duration":1,
			"epoch_length":600,
			"active_slots_coeff":0.050,
			"parameter_k":3,
			"utxo_keys":1,
			"per_pool_balance":1000000000000000,
			"pool_coin":1000000000000000,
			"funds_balance":10000000000000,
			"utxo":4000000,
			"dreps":1000
		},
		"derived":{
			"delegators_effective":1000000,
			"utxo_stuffed":4000000,
			"supply_delegated":1e+15,
			"supply_total":1010000000000000,
			"genesis_future_offset":100.25,
			"generator_duration":60,
			"shutdown_time":60
		},
		"generator":{
			"epochs":3,"init_cooldown":5,"tps":15,
			"inputs_per_tx":2,"outputs_per_tx":2,
			"tx_fee":1000000,"tx_count":900,"add_tx_size":100
		},
		"tracer":{
			"ekg":false,
			"withresources":false,
			"timeseries":false
		},
		"workloads":[],
		"node":{
			"utxo_lsmt":false,
			"ssd_directory":null,
			"tracer":true,
			"tracing_backend":"trace-dispatcher",
			"rts_flags_override":[],
			"heap_limit":null,
			"shutdown_on_slot_synced":60,
			"shutdown_on_block_synced":null,
			"verbatim":{"EnableP2P":true}
		}
	}`), 0o600))
	digest, err := FileSHA256(path)
	require.NoError(t, err)
	inputs := make(map[string]IOProfileInput, len(ioProfileRequiredInputs))
	for _, name := range ioProfileRequiredInputs {
		inputs[name] = IOProfileInput{
			Disposition: "artifact",
			Path:        path,
			SHA256:      digest,
		}
	}
	delay := int64(0)
	shutdownSlot := uint64(60)
	shutdownTime := int64(60_000_000_000)
	profile := IOProfileResolution{
		SourceRevision:     IOProfileSourceRevision,
		Name:               "fast-solo",
		Family:             "profilesEmpty",
		Scenario:           "fixed-loaded",
		EnableP2P:          true,
		PopulationIdentity: IOProfilePopulationDefined,
		MeasurementNS:      60_000_000_000,
		Genesis: IOProfileGenesis{
			SlotDurationNS:         1_000_000_000,
			EpochLength:            600,
			ActiveSlotsCoefficient: "1/20",
			SecurityParameter:      3,
			GenesisKeys:            0,
			UTxOKeys:               1,
			PerPoolBalance:         1_000_000_000_000_000,
			DelegatedSupply:        1_000_000_000_000_000,
			FundsBalance:           10_000_000_000_000,
			TotalSupply:            1_010_000_000_000_000,
			UTxO:                   4_000_000,
			StakeDelegators:        1_000_000,
			DReps:                  1_000,
			FutureOffsetNS:         100_250_000_000,
		},
		Topology: IOProfileTopology{
			Locations:        []string{"loopback"},
			Kind:             "uni-circle",
			Hosts:            1,
			PoolHosts:        1,
			SingularHosts:    1,
			DensePoolDensity: 1,
			Pools:            1,
			SingularPools:    1,
		},
		Lifecycle: IOProfileLifecycle{
			GeneratorEpochs:      3,
			GeneratorDurationNS:  60_000_000_000,
			InitCooldownNS:       5_000_000_000,
			ShutdownOnSlotSynced: &shutdownSlot,
			ShutdownTimeNS:       &shutdownTime,
		},
		Generator: IOProfileGenerator{
			TransactionsPerSecond: "15", TransactionCount: 900,
			InputsPerTx: 2, OutputsPerTx: 2, FeeLovelace: 1_000_000,
			MinimumUTxOLovelace: 10_000_000, AddTxSize: 100, TTL: 1_000_000,
		},
		Inputs: inputs,
		ArtifactRevisions: map[string]string{
			"cardano-node": IOProfileSourceRevision,
		},
		Tracer:    &IOProfileTracer{},
		Workloads: []IOProfileWorkload{},
		ReferenceNode: IOProfileReferenceNode{
			TraceForwarding:  true,
			TracingBackend:   "trace-dispatcher",
			RTSFlagsOverride: []string{},
		},
		NodeSettings: map[string]IOProfileNodeSettings{
			"node-0": {
				TransactionSubmissionStartupNS: &delay,
				StorageBackend:                 "immutable-db",
				RuntimeOptions:                 []string{},
				TracingMode:                    "structured",
				SnapshotPolicy:                 IOProfileSnapshotsScheduled,
				SnapshotIntervalSlots:          4230,
				SnapshotOffsetSlots:            1000,
				SnapshotRetention:              2,
			},
		},
	}
	declared := map[string]string{path: digest}
	bindIOProfileTopologyFixture(t, &profile, declared)
	return profile, declared
}

func TestIOProfilePreflightPreservesExternalFixedLoadedInputs(t *testing.T) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	digests, err := profile.PreflightExternalInputs(
		filepath.Join(t.TempDir(), "trial"),
	)
	require.NoError(t, err)
	require.Equal(t, declared, digests)
}

func ioChainSyncProfileFixture(
	t *testing.T,
	name string,
) (IOProfileResolution, map[string]string) {
	t.Helper()
	entry := ioProfileCatalogByName[name]
	require.NotNil(t, entry.ChainSyncReference)
	reference := *entry.ChainSyncReference
	traceForwarding := !strings.HasSuffix(name, "-notracer")
	path := filepath.Join(t.TempDir(), "resolved-chainsync-profile.json")
	document := map[string]any{
		"name":     name,
		"scenario": "chainsync",
		"preset":   reference.Preset,
		"cluster":  nil,
		"composition": map[string]any{
			"locations":           []any{"loopback"},
			"n_bft_hosts":         0,
			"n_singular_hosts":    0,
			"n_dense_hosts":       0,
			"dense_pool_density":  1,
			"with_proxy":          false,
			"with_explorer":       true,
			"with_chaindb_server": true,
			"topology":            "uni-circle",
			"n_hosts":             0,
			"n_pools":             0,
			"n_singular_pools":    0,
			"n_dense_pools":       0,
			"n_pool_hosts":        0,
		},
		"chaindb": map[string]any{
			"mainnet_chunks": map[string]any{
				"chaindb_server": reference.ChainDBServer.MainnetChunk,
				"explorer":       reference.Explorer.MainnetChunk,
			},
			"ledger_snapshot": map[string]any{
				"chaindb_server": reference.ChainDBServer.LedgerSnapshotSlot,
				"explorer":       reference.Explorer.LedgerSnapshotSlot,
			},
		},
		"genesis": map[string]any{
			"slot_duration": 1, "epoch_length": 432_000,
			"active_slots_coeff": 0.05, "parameter_k": 2_160,
			"utxo_keys": 1, "per_pool_balance": 0, "pool_coin": 0,
			"funds_balance": int64(10_000_000_000_000),
			"utxo":          0, "dreps": 0,
		},
		"derived": map[string]any{
			"delegators_effective": 0, "utxo_stuffed": 0,
			"supply_delegated":      0,
			"supply_total":          int64(10_000_000_000_000),
			"genesis_future_offset": 40,
			"shutdown_time":         reference.ShutdownOnSlotSynced,
		},
		"tracer": map[string]any{
			"ekg": false, "withresources": false, "timeseries": false,
		},
		"workloads": []any{},
		"node": map[string]any{
			"utxo_lsmt": false, "ssd_directory": nil, "tracer": traceForwarding,
			"tracing_backend":    "trace-dispatcher",
			"rts_flags_override": []string{}, "heap_limit": nil,
			"shutdown_on_slot_synced":    reference.ShutdownOnSlotSynced,
			"shutdown_on_block_synced":   nil,
			"snapshot_interval_override": nil,
			"slot_offset_override":       nil,
			"verbatim":                   map[string]any{"EnableP2P": true},
		},
	}
	raw, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	digest, err := FileSHA256(path)
	require.NoError(t, err)
	shutdown := reference.ShutdownOnSlotSynced
	shutdownNS := int64(reference.ShutdownOnSlotSynced) * int64(time.Second)
	inputs := make(map[string]IOProfileInput, len(ioProfileRequiredInputs))
	for _, inputName := range ioProfileRequiredInputs {
		inputs[inputName] = IOProfileInput{
			Disposition: "not-applicable",
			Reason:      "the prepared ChainSync lifecycle does not consume this standalone input",
		}
	}
	inputs["resolved-profile"] = IOProfileInput{
		Disposition: "artifact", Path: path, SHA256: digest,
	}
	return IOProfileResolution{
		SourceRevision:     IOProfileSourceRevision,
		Name:               name,
		Family:             "profilesChainsync",
		Scenario:           "chainsync",
		EnableP2P:          true,
		PopulationIdentity: IOProfilePopulationDefined,
		MeasurementNS:      shutdownNS,
		Genesis: IOProfileGenesis{
			SlotDurationNS: int64(time.Second), EpochLength: 432_000,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 2_160,
			UTxOKeys: 1, FundsBalance: 10_000_000_000_000,
			TotalSupply:    10_000_000_000_000,
			FutureOffsetNS: int64(40 * time.Second),
		},
		Topology: IOProfileTopology{
			Locations:         []string{"loopback"},
			Kind:              "uni-circle",
			DensePoolDensity:  1,
			WithExplorer:      true,
			WithChainDBServer: true,
		},
		ChainSync: &reference,
		Lifecycle: IOProfileLifecycle{
			ShutdownOnSlotSynced: &shutdown,
			ShutdownTimeNS:       &shutdownNS,
		},
		Inputs: inputs,
		ArtifactRevisions: map[string]string{
			"cardano-node": IOProfileSourceRevision,
		},
		Tracer:    &IOProfileTracer{},
		Workloads: []IOProfileWorkload{},
		ReferenceNode: IOProfileReferenceNode{
			TraceForwarding: traceForwarding,
			TracingBackend:  "trace-dispatcher", RTSFlagsOverride: []string{},
		},
		NodeSettings: map[string]IOProfileNodeSettings{
			"explorer": {
				StorageBackend:        IOProfileDingoCoreStorage,
				RuntimeOptions:        []string{},
				TracingMode:           IOProfileDingoTracingDisabled,
				SnapshotPolicy:        IOProfileSnapshotsScheduled,
				SnapshotIntervalSlots: 4_230, SnapshotOffsetSlots: 1_000,
				SnapshotRetention: 2,
			},
		},
	}, map[string]string{path: digest}
}

func TestIOProfileResolutionPinsChainSyncReferenceShapes(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"chainsync-early-byron",
		"chainsync-early-byron-notracer",
		"chainsync-early-alonzo",
		"chainsync-early-alonzo-notracer",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioChainSyncProfileFixture(t, name)
			err := profile.Validate(
				profile.MeasurementNS,
				[]string{"explorer"},
				declared,
			)
			require.NoError(t, err)
		})
	}
}

func TestIOProfileResolutionValidatesReferenceChainSyncEvidenceBoundary(
	t *testing.T,
) {
	t.Parallel()
	profile, declared := ioChainSyncProfileFixture(
		t,
		"chainsync-early-byron",
	)
	require.NoError(t, profile.ValidateReferenceChainSyncEvidence(
		profile.MeasurementNS,
		"explorer",
		declared,
	))

	profile.Tracer.WithResources = true
	require.Error(t, profile.ValidateReferenceChainSyncEvidence(
		profile.MeasurementNS,
		"explorer",
		declared,
	))
	profile.Tracer.WithResources = false
	profile.ReferenceNode.TraceForwarding = false
	require.Error(t, profile.ValidateReferenceChainSyncEvidence(
		profile.MeasurementNS,
		"explorer",
		declared,
	))
}

func TestIOProfileResolutionRejectsChainSyncReferenceDriftBeforeBlocker(
	t *testing.T,
) {
	t.Parallel()
	for name, mutate := range map[string]func(map[string]any){
		"missing preset": func(document map[string]any) {
			delete(document, "preset")
		},
		"preset": func(document map[string]any) {
			document["preset"] = "preview"
		},
		"missing server chunk": func(document map[string]any) {
			delete(document["chaindb"].(map[string]any)["mainnet_chunks"].(map[string]any), "chaindb_server")
		},
		"null server chunk": func(document map[string]any) {
			document["chaindb"].(map[string]any)["mainnet_chunks"].(map[string]any)["chaindb_server"] = nil
		},
		"server chunk": func(document map[string]any) {
			document["chaindb"].(map[string]any)["mainnet_chunks"].(map[string]any)["chaindb_server"] = float64(11)
		},
		"server snapshot": func(document map[string]any) {
			document["chaindb"].(map[string]any)["ledger_snapshot"].(map[string]any)["chaindb_server"] = float64(237_600)
		},
		"explorer chunk": func(document map[string]any) {
			document["chaindb"].(map[string]any)["mainnet_chunks"].(map[string]any)["explorer"] = float64(1)
		},
		"explorer snapshot": func(document map[string]any) {
			document["chaindb"].(map[string]any)["ledger_snapshot"].(map[string]any)["explorer"] = float64(1)
		},
		"shutdown slot": func(document map[string]any) {
			document["node"].(map[string]any)["shutdown_on_slot_synced"] =
				float64(237_600)
		},
		"missing block shutdown": func(document map[string]any) {
			delete(document["node"].(map[string]any), "shutdown_on_block_synced")
		},
		"non-null block shutdown": func(document map[string]any) {
			document["node"].(map[string]any)["shutdown_on_block_synced"] =
				float64(1)
		},
		"ordinary host": func(document map[string]any) {
			document["composition"].(map[string]any)["n_hosts"] = float64(1)
		},
		"missing explorer": func(document map[string]any) {
			document["composition"].(map[string]any)["with_explorer"] = false
		},
		"proxy": func(document map[string]any) {
			document["composition"].(map[string]any)["with_proxy"] = true
		},
		"missing proxy selection": func(document map[string]any) {
			delete(document["composition"].(map[string]any), "with_proxy")
		},
		"null proxy selection": func(document map[string]any) {
			document["composition"].(map[string]any)["with_proxy"] = nil
		},
		"remote location": func(document map[string]any) {
			document["composition"].(map[string]any)["locations"] =
				[]any{"eu-central-1"}
		},
		"unknown ChainDB field": func(document map[string]any) {
			document["chaindb"].(map[string]any)["digest"] = "invented"
		},
		"unknown ChainDB coordinate field": func(document map[string]any) {
			document["chaindb"].(map[string]any)["mainnet_chunks"].(map[string]any)["point"] = "invented"
		},
		"unknown composition field": func(document map[string]any) {
			document["composition"].(map[string]any)["relay_hosts"] = float64(1)
		},
		"unknown node field": func(document map[string]any) {
			document["node"].(map[string]any)["state_digest"] = "invented"
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioChainSyncProfileFixture(
				t,
				"chainsync-early-byron",
			)
			rewriteIOProfileFixture(t, &profile, declared, mutate)
			err := profile.Validate(
				profile.MeasurementNS,
				[]string{"explorer"},
				declared,
			)
			require.Error(t, err)
			require.NotContains(
				t,
				err.Error(),
				"lacks a resolution input contract",
			)
		})
	}
}

func TestIOProfileResolutionAllowsUnmodeledTopLevelProfileFields(t *testing.T) {
	t.Parallel()
	profile, declared := ioChainSyncProfileFixture(
		t,
		"chainsync-early-byron",
	)
	rewriteIOProfileFixture(
		t,
		&profile,
		declared,
		func(document map[string]any) {
			document["future_top_level_field"] = map[string]any{
				"retained": true,
			}
		},
	)
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"explorer"},
		declared,
	))
}

func TestIOProfileResolutionRejectsNonSemanticChainSyncRoles(t *testing.T) {
	t.Parallel()
	profile, declared := ioChainSyncProfileFixture(
		t,
		"chainsync-early-byron",
	)
	profile.ChainSync.ChainDBServer.Role = "node-0"
	require.ErrorContains(
		t,
		profile.Validate(
			profile.MeasurementNS,
			[]string{"explorer"},
			declared,
		),
		"declared IO ChainSync reference shape is inconsistent",
	)
}

func TestIOProfileResolutionRejectsCertifiedChainSyncStateDriftBeforeBlocker(
	t *testing.T,
) {
	t.Parallel()
	tests := map[string]func(*IOProfileChainSyncReference){
		"artifact backend": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.Artifact.Backend = "v1"
		},
		"artifact network": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.Artifact.Network = "preview"
		},
		"artifact hash": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.Artifact.Digest = strings.Repeat(
				"1",
				64,
			)
		},
		"artifact epoch": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.Artifact.Epoch++
		},
		"artifact immutable file": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.Artifact.LastImmutable++
		},
		"certificate hash": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.Artifact.CertificateHash = strings.Repeat(
				"2",
				64,
			)
		},
		"digest-list root": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.MerkleRoot = strings.Repeat(
				"3",
				64,
			)
		},
		"prefix upper chunk": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.LastImmutable++
		},
		"boundary slot": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.Tip.Slot++
		},
		"boundary hash": func(reference *IOProfileChainSyncReference) {
			reference.ChainDBServer.CertifiedPrefix.Tip.Hash = strings.Repeat(
				"4",
				64,
			)
		},
		"explorer boundary": func(reference *IOProfileChainSyncReference) {
			reference.Explorer.CertifiedPrefix.Tip.Slot++
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioChainSyncProfileFixture(
				t,
				"chainsync-early-byron",
			)
			// Re-checksum the authoritative Workbench input so the failure is
			// solely the declared certified-state drift.
			rewriteIOProfileFixture(
				t,
				&profile,
				declared,
				func(map[string]any) {},
			)
			mutate(profile.ChainSync)
			err := profile.Validate(
				profile.MeasurementNS,
				[]string{"explorer"},
				declared,
			)
			require.Error(t, err)
			require.NotContains(
				t,
				err.Error(),
				"lacks a resolution input contract",
			)
		})
	}
}

func TestIOProfileChainSyncReferenceJSONRequiresCertifiedState(t *testing.T) {
	t.Parallel()
	reference := ioProfileChainSyncReferences["chainsync-early-byron"]
	raw, err := json.Marshal(reference)
	require.NoError(t, err)

	tests := map[string]func(map[string]any){
		"missing certified prefix": func(document map[string]any) {
			delete(document["explorer"].(map[string]any), "certified_prefix")
		},
		"missing artifact": func(document map[string]any) {
			delete(certifiedPrefixJSON(document), "artifact")
		},
		"missing backend": func(document map[string]any) {
			delete(certifiedArtifactJSON(document), "backend")
		},
		"missing network": func(document map[string]any) {
			delete(certifiedArtifactJSON(document), "network")
		},
		"missing artifact hash": func(document map[string]any) {
			delete(certifiedArtifactJSON(document), "digest")
		},
		"missing artifact epoch": func(document map[string]any) {
			delete(certifiedArtifactJSON(document), "epoch")
		},
		"missing artifact upper bound": func(document map[string]any) {
			delete(certifiedArtifactJSON(document), "last_immutable")
		},
		"missing certificate": func(document map[string]any) {
			delete(certifiedArtifactJSON(document), "certificate_hash")
		},
		"missing digest-list root": func(document map[string]any) {
			delete(certifiedPrefixJSON(document), "merkle_root")
		},
		"missing prefix upper chunk": func(document map[string]any) {
			delete(certifiedPrefixJSON(document), "last_immutable")
		},
		"missing boundary": func(document map[string]any) {
			delete(certifiedPrefixJSON(document), "tip")
		},
		"missing boundary slot": func(document map[string]any) {
			delete(certifiedTipJSON(document), "slot")
		},
		"missing boundary hash": func(document map[string]any) {
			delete(certifiedTipJSON(document), "hash")
		},
		"unknown role field": func(document map[string]any) {
			document["explorer"].(map[string]any)["origin"] = true
		},
		"unknown prefix field": func(document map[string]any) {
			certifiedPrefixJSON(document)["prepared"] = true
		},
		"unknown artifact field": func(document map[string]any) {
			certifiedArtifactJSON(document)["location"] = "invented"
		},
		"unknown boundary field": func(document map[string]any) {
			certifiedTipJSON(document)["block"] = float64(1)
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			mutate(document)
			mutated, err := json.Marshal(document)
			require.NoError(t, err)
			var decoded IOProfileChainSyncReference
			require.Error(t, json.Unmarshal(mutated, &decoded))
		})
	}
}

func certifiedPrefixJSON(document map[string]any) map[string]any {
	return document["explorer"].(map[string]any)["certified_prefix"].(map[string]any)
}

func certifiedArtifactJSON(document map[string]any) map[string]any {
	return certifiedPrefixJSON(document)["artifact"].(map[string]any)
}

func certifiedTipJSON(document map[string]any) map[string]any {
	return certifiedPrefixJSON(document)["tip"].(map[string]any)
}

func TestIOProfileResolutionRejectsUndeclaredResolvedWorkload(t *testing.T) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	rewriteIOProfileFixture(
		t,
		&profile,
		declared,
		func(document map[string]any) {
			document["workloads"] = []any{map[string]any{
				"name":       "latency",
				"parameters": map[string]any{},
				"entrypoints": map[string]any{
					"pre_generator": nil,
					"producers":     "latency",
				},
				"before_nodes": false,
				"wait_pools":   false,
			}}
		},
	)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "declared IO workloads differ from the resolved profile")
}

func pinnedIOWorkload(
	name string,
	parameters map[string]any,
	preGenerator any,
	producers string,
	beforeNodes bool,
	waitPools bool,
) map[string]any {
	return map[string]any{
		"name":       name,
		"parameters": parameters,
		"entrypoints": map[string]any{
			"pre_generator": preGenerator,
			"producers":     producers,
		},
		"before_nodes": beforeNodes,
		"wait_pools":   waitPools,
	}
}

func declaredIOWorkloads(
	t *testing.T,
	descriptors ...map[string]any,
) []IOProfileWorkload {
	t.Helper()
	raw, err := json.Marshal(descriptors)
	require.NoError(t, err)
	var workloads []IOProfileWorkload
	require.NoError(t, json.Unmarshal(raw, &workloads))
	return workloads
}

func applyIOWorkloadFixture(
	t *testing.T,
	profile *IOProfileResolution,
	declared map[string]string,
	descriptors ...map[string]any,
) {
	t.Helper()
	profile.Workloads = declaredIOWorkloads(t, descriptors...)
	rewriteIOProfileFixture(
		t,
		profile,
		declared,
		func(document map[string]any) {
			values := make([]any, len(descriptors))
			for index := range descriptors {
				values[index] = descriptors[index]
			}
			document["workloads"] = values
		},
	)
}

func TestIOProfileResolutionPinsDistinctWorkloadDescriptors(t *testing.T) {
	t.Parallel()
	workflowGenerator := "workflow_generator"
	tests := map[string]map[string]any{
		"latency": pinnedIOWorkload(
			"latency", map[string]any{}, nil, "latency", false, false,
		),
		"voting split only": pinnedIOWorkload(
			"voting", map[string]any{
				"outs_per_split_transaction": 193,
				"submit_vote":                false,
			}, workflowGenerator, "workflow_producer", false, true,
		),
		"voting one vote": pinnedIOWorkload(
			"voting", map[string]any{
				"outs_per_split_transaction": 193,
				"submit_vote":                true,
				"votes_per_tx":               1,
			}, workflowGenerator, "workflow_producer", false, true,
		),
		"voting two votes": pinnedIOWorkload(
			"voting", map[string]any{
				"outs_per_split_transaction": 193,
				"submit_vote":                true,
				"votes_per_tx":               2,
			}, workflowGenerator, "workflow_producer", false, true,
		),
		"cgroup memory": pinnedIOWorkload(
			"cgroup_memory", map[string]any{}, nil, "cgroup_memory", true, true,
		),
	}
	for name, descriptor := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			applyIOWorkloadFixture(t, &profile, declared, descriptor)
			require.NoError(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			))
		})
	}
}

func TestIOProfileResolutionRequiresCompleteWorkloadContract(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"missing workloads", func(document map[string]any) { delete(document, "workloads") }},
		{"null workloads", func(document map[string]any) { document["workloads"] = nil }},
		{"null workload", func(document map[string]any) { document["workloads"] = []any{nil} }},
		{"missing name", func(document map[string]any) { delete(document["workloads"].([]any)[0].(map[string]any), "name") }},
		{"null name", func(document map[string]any) { document["workloads"].([]any)[0].(map[string]any)["name"] = nil }},
		{"missing parameters", func(document map[string]any) { delete(document["workloads"].([]any)[0].(map[string]any), "parameters") }},
		{"null parameters", func(document map[string]any) { document["workloads"].([]any)[0].(map[string]any)["parameters"] = nil }},
		{"non-object parameters", func(document map[string]any) {
			document["workloads"].([]any)[0].(map[string]any)["parameters"] = []any{}
		}},
		{"missing entrypoints", func(document map[string]any) {
			delete(document["workloads"].([]any)[0].(map[string]any), "entrypoints")
		}},
		{"null entrypoints", func(document map[string]any) { document["workloads"].([]any)[0].(map[string]any)["entrypoints"] = nil }},
		{"missing pre-generator", func(document map[string]any) {
			delete(document["workloads"].([]any)[0].(map[string]any)["entrypoints"].(map[string]any), "pre_generator")
		}},
		{"missing producers", func(document map[string]any) {
			delete(document["workloads"].([]any)[0].(map[string]any)["entrypoints"].(map[string]any), "producers")
		}},
		{"null producers", func(document map[string]any) {
			document["workloads"].([]any)[0].(map[string]any)["entrypoints"].(map[string]any)["producers"] = nil
		}},
		{"missing before nodes", func(document map[string]any) {
			delete(document["workloads"].([]any)[0].(map[string]any), "before_nodes")
		}},
		{"null before nodes", func(document map[string]any) { document["workloads"].([]any)[0].(map[string]any)["before_nodes"] = nil }},
		{"missing wait pools", func(document map[string]any) { delete(document["workloads"].([]any)[0].(map[string]any), "wait_pools") }},
		{"null wait pools", func(document map[string]any) { document["workloads"].([]any)[0].(map[string]any)["wait_pools"] = nil }},
		{"unknown workload field", func(document map[string]any) { document["workloads"].([]any)[0].(map[string]any)["other"] = false }},
		{"unknown entrypoint field", func(document map[string]any) {
			document["workloads"].([]any)[0].(map[string]any)["entrypoints"].(map[string]any)["other"] = false
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			latency := pinnedIOWorkload(
				"latency", map[string]any{}, nil, "latency", false, false,
			)
			profile, declared := ioProfileFixture(t)
			profile.Workloads = declaredIOWorkloads(t, latency)
			rewriteIOProfileFixture(
				t,
				&profile,
				declared,
				func(document map[string]any) {
					document["workloads"] = []any{latency}
					test.mutate(document)
				},
			)
			require.Error(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			))
		})
	}

	profile, declared := ioProfileFixture(t)
	profile.Workloads = nil
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "declared IO profile lacks workloads")
}

func TestIOProfileResolutionRejectsInvalidDuplicateOrReorderedWorkloads(
	t *testing.T,
) {
	t.Parallel()
	latency := pinnedIOWorkload(
		"latency", map[string]any{}, nil, "latency", false, false,
	)
	cgroup := pinnedIOWorkload(
		"cgroup_memory", map[string]any{}, nil, "cgroup_memory", true, true,
	)

	profile, declared := ioProfileFixture(t)
	invalid := pinnedIOWorkload(
		"../latency", map[string]any{}, nil, "latency", false, false,
	)
	applyIOWorkloadFixture(t, &profile, declared, invalid)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS, []string{"node-0"}, declared,
	), "invalid IO workload name")

	profile, declared = ioProfileFixture(t)
	applyIOWorkloadFixture(t, &profile, declared, latency, latency)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS, []string{"node-0"}, declared,
	), "duplicate IO workload name")

	profile, declared = ioProfileFixture(t)
	applyIOWorkloadFixture(t, &profile, declared, latency, cgroup)
	profile.Workloads[0], profile.Workloads[1] =
		profile.Workloads[1], profile.Workloads[0]
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS, []string{"node-0"}, declared,
	), "declared IO workloads differ from the resolved profile")
}

func TestIOProfileResolutionRejectsWorkloadDeclarationDrift(t *testing.T) {
	t.Parallel()
	latency := pinnedIOWorkload(
		"latency", map[string]any{}, nil, "latency", false, false,
	)
	preGenerator := "generator"
	for name, mutate := range map[string]func(*IOProfileWorkload){
		"name":          func(workload *IOProfileWorkload) { workload.Name = "other" },
		"parameters":    func(workload *IOProfileWorkload) { workload.Parameters = json.RawMessage(`{"changed":true}`) },
		"pre-generator": func(workload *IOProfileWorkload) { workload.Entrypoints.PreGenerator = &preGenerator },
		"producers":     func(workload *IOProfileWorkload) { workload.Entrypoints.Producers = "other" },
		"before nodes":  func(workload *IOProfileWorkload) { workload.BeforeNodes = true },
		"wait pools":    func(workload *IOProfileWorkload) { workload.WaitPools = true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			applyIOWorkloadFixture(t, &profile, declared, latency)
			mutate(&profile.Workloads[0])
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "declared IO workloads differ from the resolved profile")
		})
	}
}

func TestIOProfileResolutionRequiresCompleteResolvedTracerSettings(
	t *testing.T,
) {
	t.Parallel()
	for _, field := range []string{"", "ekg", "withresources", "timeseries"} {
		name := field
		if name == "" {
			name = "tracer"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			rewriteIOProfileFixture(
				t,
				&profile,
				declared,
				func(document map[string]any) {
					if field == "" {
						delete(document, "tracer")
						return
					}
					delete(document["tracer"].(map[string]any), field)
				},
			)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "resolved IO profile lacks complete tracer settings")
		})
	}
}

func TestIOProfileResolutionPinsResolvedTracerSettings(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*IOProfileTracer){
		"ekg":           func(tracer *IOProfileTracer) { tracer.EKG = true },
		"withresources": func(tracer *IOProfileTracer) { tracer.WithResources = true },
		"timeseries":    func(tracer *IOProfileTracer) { tracer.Timeseries = true },
	}
	for field, mutate := range tests {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			rewriteIOProfileFixture(
				t,
				&profile,
				declared,
				func(document map[string]any) {
					document["tracer"].(map[string]any)[field] = true
				},
			)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "declared IO tracer settings differ from the resolved profile")

			mutate(profile.Tracer)
			require.NoError(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			))
		})
	}
}

func TestIOProfileResolutionRejectsIncompleteDeclaredOrExtendedResolvedTracer(
	t *testing.T,
) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	profile.Tracer = nil
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "declared IO profile lacks tracer settings")
	for _, field := range []string{"ekg", "withresources", "timeseries"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			raw, err := json.Marshal(profile)
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			delete(document["tracer"].(map[string]any), field)
			raw, err = json.Marshal(document)
			require.NoError(t, err)
			var decoded IOProfileResolution
			require.NoError(t, json.Unmarshal(raw, &decoded))
			require.ErrorContains(t, decoded.Validate(
				decoded.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "declared IO tracer lacks "+field)
		})
	}

	profile, declared = ioProfileFixture(t)
	rewriteIOProfileFixture(
		t,
		&profile,
		declared,
		func(document map[string]any) {
			document["tracer"].(map[string]any)["other"] = false
		},
	)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "unknown field \"other\"")
}

func rewriteIOProfileFixture(
	t *testing.T,
	profile *IOProfileResolution,
	declared map[string]string,
	mutate func(map[string]any),
) {
	t.Helper()
	path := profile.Inputs["resolved-profile"].Path
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, json.Unmarshal(raw, &document))
	mutate(document)
	raw, err = json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	digest, err := FileSHA256(path)
	require.NoError(t, err)
	declared[path] = digest
	for name, input := range profile.Inputs {
		if input.Path == path {
			input.SHA256 = digest
			profile.Inputs[name] = input
		}
	}
}

func bindIOProfileTopologyFixture(
	t *testing.T,
	profile *IOProfileResolution,
	declared map[string]string,
) {
	t.Helper()
	input := writeIOTopologyFixture(
		t,
		ioTopologyFixture(t, profile.Topology),
	)
	profile.Inputs["topology"] = input
	declared[input.Path] = input.SHA256
}

func rewriteIOProfileTopologyFixture(
	t *testing.T,
	profile *IOProfileResolution,
	declared map[string]string,
	mutate func(*ioTopologyTestDocument),
) {
	t.Helper()
	input := profile.Inputs["topology"]
	raw, err := os.ReadFile(input.Path)
	require.NoError(t, err)
	var document ioTopologyTestDocument
	require.NoError(t, json.Unmarshal(raw, &document))
	mutate(&document)
	raw, err = json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(input.Path, raw, 0o600))
	digest, err := FileSHA256(input.Path)
	require.NoError(t, err)
	input.SHA256 = digest
	profile.Inputs["topology"] = input
	declared[input.Path] = digest
}

func nonGeneratorIOScenarioFixture(
	t *testing.T,
	scenario string,
	mutate func(*ioResolvedProfile),
) (IOProfileResolution, ioResolvedProfile, ioProfileScenarioContract) {
	t.Helper()
	profile := IOProfileResolution{
		Scenario: scenario,
		Inputs: map[string]IOProfileInput{
			"generator": {
				Disposition: "not-applicable",
				Reason:      scenario + " has no transaction generator",
			},
		},
	}
	resolved := ioResolvedProfile{Scenario: scenario}
	resolved.Generator.Epochs = json.Number("0")
	resolved.Generator.InitCooldown = json.Number("-1")
	resolved.Derived.GeneratorDuration = json.Number("0")
	mutate(&resolved)
	contract, err := resolved.scenarioContract()
	require.NoError(t, err)
	return profile, resolved, contract
}

type idleIOProfileCase struct {
	name                   string
	slotDurationNS         int64
	epochLength            uint64
	activeSlotsCoefficient string
	securityParameter      uint64
	futureOffsetNS         int64
	measurementNS          int64
	snapshotIntervalSlots  uint64
}

func idleIOProfileFixture(
	t *testing.T,
	test idleIOProfileCase,
) (IOProfileResolution, map[string]string, []string) {
	t.Helper()
	profile, declared := ioProfileFixture(t)
	profile.Name = test.name
	profile.Family = "profilesIdle"
	profile.Scenario = "idle"
	profile.MeasurementNS = test.measurementNS
	profile.Genesis = IOProfileGenesis{
		SlotDurationNS:         test.slotDurationNS,
		EpochLength:            test.epochLength,
		ActiveSlotsCoefficient: test.activeSlotsCoefficient,
		SecurityParameter:      test.securityParameter,
		UTxOKeys:               1,
		PerPoolBalance:         1_000_000_000_000_000,
		DelegatedSupply:        6_000_000_000_000_000,
		FundsBalance:           10_000_000_000_000,
		TotalSupply:            6_010_000_000_000_000,
		StakeDelegators:        6,
		FutureOffsetNS:         test.futureOffsetNS,
	}
	profile.Topology.Hosts = 6
	profile.Topology.PoolHosts = 6
	profile.Topology.SingularHosts = 6
	profile.Topology.Pools = 6
	profile.Topology.SingularPools = 6
	profile.Lifecycle = IOProfileLifecycle{}
	profile.Generator = IOProfileGenerator{}
	profile.Plutus = nil
	profile.Inputs["generator"] = IOProfileInput{
		Disposition: "not-applicable",
		Reason:      "idle scenario has no transaction generator",
	}
	settings := profile.NodeSettings["node-0"]
	settings.SnapshotIntervalSlots = test.snapshotIntervalSlots
	eligible := []string{
		"node-0",
		"node-1",
		"node-2",
		"node-3",
		"node-4",
		"node-5",
	}
	profile.NodeSettings = make(map[string]IOProfileNodeSettings, len(eligible))
	for _, name := range eligible {
		profile.NodeSettings[name] = settings
	}
	rewriteIOProfileFixture(
		t,
		&profile,
		declared,
		func(document map[string]any) {
			document["name"] = test.name
			document["scenario"] = "idle"
			composition := document["composition"].(map[string]any)
			for _, field := range []string{
				"n_hosts", "n_pools", "n_pool_hosts", "n_singular_hosts",
				"n_singular_pools",
			} {
				composition[field] = 6
			}
			genesis := document["genesis"].(map[string]any)
			genesis["slot_duration"] = float64(
				test.slotDurationNS,
			) / float64(
				time.Second,
			)
			genesis["epoch_length"] = test.epochLength
			coefficient, ok := new(
				big.Rat,
			).SetString(test.activeSlotsCoefficient)
			require.True(t, ok)
			coefficientValue, _ := coefficient.Float64()
			genesis["active_slots_coeff"] = coefficientValue
			genesis["parameter_k"] = test.securityParameter
			genesis["utxo"] = 0
			genesis["dreps"] = 0
			generator := document["generator"].(map[string]any)
			generator["epochs"] = 3
			generator["init_cooldown"] = 5
			generator["tps"] = 12
			generator["inputs_per_tx"] = 2
			generator["outputs_per_tx"] = 2
			generator["tx_fee"] = 1_000_000
			generator["tx_count"] = test.measurementNS / int64(time.Second) * 12
			generator["add_tx_size"] = 100
			generator["plutus"] = map[string]any{"script": nil, "type": nil}
			derived := document["derived"].(map[string]any)
			derived["delegators_effective"] = 6
			derived["utxo_stuffed"] = 0
			derived["supply_delegated"] = int64(6_000_000_000_000_000)
			derived["supply_total"] = int64(6_010_000_000_000_000)
			derived["genesis_future_offset"] = test.futureOffsetNS / int64(
				time.Second,
			)
			derived["generator_duration"] = test.measurementNS / int64(
				time.Second,
			)
			derived["shutdown_time"] = nil
			node := document["node"].(map[string]any)
			node["shutdown_on_slot_synced"] = nil
			node["shutdown_on_block_synced"] = nil
		},
	)
	bindIOProfileTopologyFixture(t, &profile, declared)
	return profile, declared, eligible
}

func TestIOProfileResolutionValidatesIdleContract(t *testing.T) {
	t.Parallel()
	// Values are the consumed fields from the pinned all-profiles.json records.
	idleProfiles := []idleIOProfileCase{
		{
			name: "devops", slotDurationNS: 200_000_000,
			epochLength: 1000, activeSlotsCoefficient: "1/10",
			securityParameter: 10, futureOffsetNS: 50_000_000_000,
			measurementNS: 600_000_000_000, snapshotIntervalSlots: 21150,
		},
		{
			name: "idle", slotDurationNS: int64(time.Second),
			epochLength: 600, activeSlotsCoefficient: "1/20",
			securityParameter: 3, futureOffsetNS: 40_000_000_000,
			measurementNS: 1_800_000_000_000, snapshotIntervalSlots: 4230,
		},
	}

	for _, test := range idleProfiles {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			profile, declared, eligible := idleIOProfileFixture(t, test)
			require.NoError(t, profile.Validate(
				profile.MeasurementNS,
				eligible,
				declared,
			))
		})
	}

	t.Run("generator artifact", func(t *testing.T) {
		t.Parallel()
		profile, declared, eligible := idleIOProfileFixture(t, idleProfiles[1])
		input := profile.Inputs["resolved-profile"]
		profile.Inputs["generator"] = input
		require.ErrorContains(t, profile.Validate(
			profile.MeasurementNS,
			eligible,
			declared,
		), "idle IO profile requires generator input to be not applicable")
	})

	t.Run("termination", func(t *testing.T) {
		t.Parallel()
		profile, declared, eligible := idleIOProfileFixture(t, idleProfiles[1])
		target := uint64(60)
		profile.Lifecycle.ShutdownOnSlotSynced = &target
		rewriteIOProfileFixture(
			t,
			&profile,
			declared,
			func(document map[string]any) {
				document["node"].(map[string]any)["shutdown_on_slot_synced"] = 60
			},
		)
		require.ErrorContains(t, profile.Validate(
			profile.MeasurementNS,
			eligible,
			declared,
		), "idle IO profile must not declare node shutdown")
	})
}

func cloudIOProfileFixture(
	t *testing.T,
	ssd bool,
) (IOProfileResolution, map[string]string, []string) {
	t.Helper()
	profile, declared := ioProfileFixture(t)
	profile.Name = "fast-nomadperf"
	profile.Family = "profilesCloud"
	if ssd {
		profile.Name = "fast-nomadperfssd"
		profile.Family = "profilesScalingCloud"
	}
	profile.MeasurementNS = 600 * int64(time.Second)
	profile.Genesis = IOProfileGenesis{
		SlotDurationNS:         int64(time.Second),
		EpochLength:            600,
		ActiveSlotsCoefficient: "1/20",
		SecurityParameter:      3,
		UTxOKeys:               1,
		PerPoolBalance:         1_000_000_000_000_000,
		DelegatedSupply:        52_000_000_000_000_000,
		FundsBalance:           10_000_000_000_000,
		TotalSupply:            52_010_000_000_000_000,
		StakeDelegators:        52,
		FutureOffsetNS:         40 * int64(time.Second),
	}
	profile.Topology = IOProfileTopology{
		Locations: []string{
			"eu-central-1",
			"us-east-1",
			"ap-southeast-2",
		},
		Kind:             "torus-dense",
		Hosts:            52,
		PoolHosts:        52,
		SingularHosts:    52,
		DensePoolDensity: 1,
		Pools:            52,
		SingularPools:    52,
		WithExplorer:     true,
	}
	shutdownBlock := uint64(1)
	profile.Lifecycle = IOProfileLifecycle{
		GeneratorEpochs:       3,
		GeneratorDurationNS:   600 * int64(time.Second),
		InitCooldownNS:        5 * int64(time.Second),
		ShutdownOnBlockSynced: &shutdownBlock,
	}
	profile.Generator.TransactionCount = 9000
	profile.Cluster = pinnedIOProfileDeployment(ssd)
	settings := profile.NodeSettings["node-0"]
	eligible := make([]string, 52)
	profile.NodeSettings = make(map[string]IOProfileNodeSettings, len(eligible))
	for i := range eligible {
		name := "node-" + strconv.Itoa(i)
		eligible[i] = name
		profile.NodeSettings[name] = settings
	}
	rewriteIOProfileFixture(
		t,
		&profile,
		declared,
		func(document map[string]any) {
			document["name"] = profile.Name
			document["cluster"] = deploymentJSONFixture(ssd)
			composition := document["composition"].(map[string]any)
			composition["locations"] = []any{
				"eu-central-1", "us-east-1", "ap-southeast-2",
			}
			composition["topology"] = "torus-dense"
			composition["with_explorer"] = true
			for _, field := range []string{
				"n_hosts", "n_pools", "n_pool_hosts", "n_singular_hosts",
				"n_singular_pools",
			} {
				composition[field] = 52
			}
			genesis := document["genesis"].(map[string]any)
			genesis["utxo"] = 0
			genesis["dreps"] = 0
			derived := document["derived"].(map[string]any)
			derived["delegators_effective"] = 52
			derived["utxo_stuffed"] = 0
			derived["supply_delegated"] = int64(52_000_000_000_000_000)
			derived["supply_total"] = int64(52_010_000_000_000_000)
			derived["genesis_future_offset"] = 40
			derived["generator_duration"] = 600
			derived["shutdown_time"] = nil
			generator := document["generator"].(map[string]any)
			generator["tx_count"] = 9000
			generator["plutus"] = map[string]any{"script": nil, "type": nil}
			node := document["node"].(map[string]any)
			node["shutdown_on_slot_synced"] = nil
			node["shutdown_on_block_synced"] = 1
			node["snapshot_interval_override"] = nil
			node["slot_offset_override"] = nil
		},
	)
	bindIOProfileTopologyFixture(t, &profile, declared)
	return profile, declared, eligible
}

func pinnedIOProfileDeployment(ssd bool) *IOProfileDeployment {
	if !ssd {
		explorerStorage := uint64(14_155_776)
		producerStorage := uint64(12_582_912)
		return &IOProfileDeployment{
			AWS: IOProfileDeploymentAWS{
				InstanceType: IOProfileDeploymentInstanceTypes{
					Explorer: "m5.4xlarge", Producer: "c5d.2xlarge",
				},
				UsePublicRouting: true,
			},
			KeepRunning: true,
			MinimumStorage: &IOProfileDeploymentRoleValues{
				Explorer: &explorerStorage, Producer: &producerStorage,
			},
			Nomad: IOProfileDeploymentNomad{
				Class: "perf", FetchLogsSSH: true, Namespace: "perf",
				Resources: IOProfileDeploymentResources{
					Explorer: IOProfileDeploymentRoleResources{
						Cores: 16, Memory: 32_000, MemoryMax: 64_000,
					},
					Producer: IOProfileDeploymentRoleResources{
						Cores: 8, Memory: 15_400, MemoryMax: 16_000,
					},
				},
			},
		}
	}
	volumes := []IOProfileDeploymentHostVolume{
		{Destination: "/ssd1", Source: "ssd1"},
		{Destination: "/ssd2", Source: "ssd2"},
	}
	return &IOProfileDeployment{
		AWS: IOProfileDeploymentAWS{
			InstanceType: IOProfileDeploymentInstanceTypes{
				Explorer: "r5d.4xlarge", Producer: "r5d.4xlarge",
			},
			UsePublicRouting: true,
		},
		KeepRunning: true,
		Nomad: IOProfileDeploymentNomad{
			Class: "perf-ssd", FetchLogsSSH: true, Namespace: "perf-ssd",
			HostVolumes: &IOProfileDeploymentHostVolumes{
				Explorer: slices.Clone(
					volumes,
				), Producer: slices.Clone(volumes),
			},
			Resources: IOProfileDeploymentResources{
				Explorer: IOProfileDeploymentRoleResources{
					Cores: 16, Memory: 120_000, MemoryMax: 124_000,
				},
				Producer: IOProfileDeploymentRoleResources{
					Cores: 16, Memory: 120_000, MemoryMax: 124_000,
				},
			},
		},
	}
}

func deploymentJSONFixture(ssd bool) map[string]any {
	if !ssd {
		return map[string]any{
			"aws": map[string]any{
				"instance_type": map[string]any{
					"explorer": "m5.4xlarge", "producer": "c5d.2xlarge",
				},
				"use_public_routing": true,
			},
			"keep_running": true,
			"minimun_storage": map[string]any{
				"explorer": 14_155_776, "producer": 12_582_912,
			},
			"nomad": map[string]any{
				"class": "perf", "fetch_logs_ssh": true,
				"host_volumes": nil, "namespace": "perf",
				"resources": map[string]any{
					"explorer": map[string]any{
						"cores": 16, "memory": 32_000, "memory_max": 64_000,
					},
					"producer": map[string]any{
						"cores": 8, "memory": 15_400, "memory_max": 16_000,
					},
				},
			},
		}
	}
	volumes := []any{
		map[string]any{
			"destination": "/ssd1", "read_only": false, "source": "ssd1",
		},
		map[string]any{
			"destination": "/ssd2", "read_only": false, "source": "ssd2",
		},
	}
	return map[string]any{
		"aws": map[string]any{
			"instance_type": map[string]any{
				"explorer": "r5d.4xlarge", "producer": "r5d.4xlarge",
			},
			"use_public_routing": true,
		},
		"keep_running":    true,
		"minimun_storage": nil,
		"nomad": map[string]any{
			"class": "perf-ssd", "fetch_logs_ssh": true,
			"host_volumes": map[string]any{
				"explorer": volumes, "producer": volumes,
			},
			"namespace": "perf-ssd",
			"resources": map[string]any{
				"explorer": map[string]any{
					"cores": 16, "memory": 120_000, "memory_max": 124_000,
				},
				"producer": map[string]any{
					"cores": 16, "memory": 120_000, "memory_max": 124_000,
				},
			},
		},
	}
}

func TestIOProfileResolutionValidatesCloudDeploymentContract(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		ssd  bool
	}{{name: "perf"}, {name: "perf-ssd", ssd: true}} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			profile, declared, eligible := cloudIOProfileFixture(t, test.ssd)
			require.NoError(t, profile.Validate(
				profile.MeasurementNS,
				eligible,
				declared,
			))
		})
	}
}

func TestIOProfileResolutionRejectsSemanticTopologyMutationWithFreshDigest(
	t *testing.T,
) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		mutate    func(*ioTopologyTestDocument)
		wantError string
	}{
		{
			name: "role",
			mutate: func(document *ioTopologyTestDocument) {
				document.CoreNodes[0].StakePool = false
			},
			wantError: "unexpected pool marker",
		},
		{
			name: "region",
			mutate: func(document *ioTopologyTestDocument) {
				document.CoreNodes[0].Region = "us-west-2"
			},
			wantError: "unexpected node identity",
		},
		{
			name: "core edge",
			mutate: func(document *ioTopologyTestDocument) {
				document.CoreNodes[0].Producers[0] = "node-99"
			},
			wantError: "declared network shape",
		},
		{
			name: "explorer edge",
			mutate: func(document *ioTopologyTestDocument) {
				document.RelayNodes[0].Producers[0] = "node-99"
			},
			wantError: "declared network shape",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			profile, declared, eligible := cloudIOProfileFixture(t, false)
			rewriteIOProfileTopologyFixture(
				t,
				&profile,
				declared,
				test.mutate,
			)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				eligible,
				declared,
			), test.wantError)
		})
	}
}

func TestIOProfileResolutionRequiresResolvedDeploymentField(t *testing.T) {
	t.Parallel()
	profile, declared, eligible := cloudIOProfileFixture(t, false)
	rewriteIOProfileFixture(
		t,
		&profile,
		declared,
		func(document map[string]any) {
			delete(document, "cluster")
		},
	)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		eligible,
		declared,
	), "resolved IO profile cluster is missing")
}

func TestIOProfileResolutionEnforcesDeploymentApplicability(t *testing.T) {
	t.Parallel()
	t.Run("cloud declaration is required", func(t *testing.T) {
		t.Parallel()
		profile, declared, eligible := cloudIOProfileFixture(t, false)
		profile.Cluster = nil
		require.ErrorContains(t, profile.Validate(
			profile.MeasurementNS,
			eligible,
			declared,
		), "requires a declared deployment")
	})
	t.Run("cloud artifact deployment is required", func(t *testing.T) {
		t.Parallel()
		profile, declared, eligible := cloudIOProfileFixture(t, false)
		rewriteIOProfileFixture(
			t,
			&profile,
			declared,
			func(document map[string]any) {
				document["cluster"] = nil
			},
		)
		require.ErrorContains(t, profile.Validate(
			profile.MeasurementNS,
			eligible,
			declared,
		), "resolved IO profile requires a deployment")
	})
	t.Run("local matching deployment is rejected", func(t *testing.T) {
		t.Parallel()
		profile, declared := ioProfileFixture(t)
		profile.Cluster = pinnedIOProfileDeployment(false)
		rewriteIOProfileFixture(
			t,
			&profile,
			declared,
			func(document map[string]any) {
				document["cluster"] = deploymentJSONFixture(false)
			},
		)
		require.ErrorContains(t, profile.Validate(
			profile.MeasurementNS,
			[]string{"node-0"},
			declared,
		), "deployment does not apply to this catalog profile")
	})
	t.Run("local artifact deployment is rejected", func(t *testing.T) {
		t.Parallel()
		profile, declared := ioProfileFixture(t)
		rewriteIOProfileFixture(
			t,
			&profile,
			declared,
			func(document map[string]any) {
				document["cluster"] = deploymentJSONFixture(false)
			},
		)
		require.ErrorContains(t, profile.Validate(
			profile.MeasurementNS,
			[]string{"node-0"},
			declared,
		), "resolved IO deployment does not apply to this catalog profile")
	})
}

func TestIOProfileResolutionRejectsDeploymentDrift(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*IOProfileDeployment){
		"keep running": func(cluster *IOProfileDeployment) {
			cluster.KeepRunning = false
		},
		"minimum storage": func(cluster *IOProfileDeployment) {
			cluster.MinimumStorage = nil
		},
		"explorer minimum storage": func(cluster *IOProfileDeployment) {
			value := *cluster.MinimumStorage.Explorer + 1
			cluster.MinimumStorage.Explorer = &value
		},
		"producer minimum storage": func(cluster *IOProfileDeployment) {
			value := *cluster.MinimumStorage.Producer + 1
			cluster.MinimumStorage.Producer = &value
		},
		"explorer instance type": func(cluster *IOProfileDeployment) {
			cluster.AWS.InstanceType.Explorer = "other"
		},
		"producer instance type": func(cluster *IOProfileDeployment) {
			cluster.AWS.InstanceType.Producer = "other"
		},
		"public routing": func(cluster *IOProfileDeployment) {
			cluster.AWS.UsePublicRouting = false
		},
		"Nomad class": func(cluster *IOProfileDeployment) {
			cluster.Nomad.Class = "other"
		},
		"Nomad namespace": func(cluster *IOProfileDeployment) {
			cluster.Nomad.Namespace = "other"
		},
		"SSH logs": func(cluster *IOProfileDeployment) {
			cluster.Nomad.FetchLogsSSH = false
		},
		"explorer cores": func(cluster *IOProfileDeployment) {
			cluster.Nomad.Resources.Explorer.Cores++
		},
		"explorer memory": func(cluster *IOProfileDeployment) {
			cluster.Nomad.Resources.Explorer.Memory++
		},
		"explorer maximum memory": func(cluster *IOProfileDeployment) {
			cluster.Nomad.Resources.Explorer.MemoryMax++
		},
		"producer cores": func(cluster *IOProfileDeployment) {
			cluster.Nomad.Resources.Producer.Cores++
		},
		"producer memory": func(cluster *IOProfileDeployment) {
			cluster.Nomad.Resources.Producer.Memory++
		},
		"producer maximum memory": func(cluster *IOProfileDeployment) {
			cluster.Nomad.Resources.Producer.MemoryMax++
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared, eligible := cloudIOProfileFixture(t, false)
			mutate(profile.Cluster)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				eligible,
				declared,
			), "declared IO deployment differs")
		})
	}

	volumeTests := map[string]func(*IOProfileDeployment){
		"host volumes": func(cluster *IOProfileDeployment) {
			cluster.Nomad.HostVolumes = nil
		},
		"explorer destination": func(cluster *IOProfileDeployment) {
			cluster.Nomad.HostVolumes.Explorer[0].Destination = "/other"
		},
		"explorer read-only": func(cluster *IOProfileDeployment) {
			cluster.Nomad.HostVolumes.Explorer[0].ReadOnly = true
		},
		"explorer source": func(cluster *IOProfileDeployment) {
			cluster.Nomad.HostVolumes.Explorer[0].Source = "other"
		},
		"producer destination": func(cluster *IOProfileDeployment) {
			cluster.Nomad.HostVolumes.Producer[0].Destination = "/other"
		},
		"producer read-only": func(cluster *IOProfileDeployment) {
			cluster.Nomad.HostVolumes.Producer[0].ReadOnly = true
		},
		"producer source": func(cluster *IOProfileDeployment) {
			cluster.Nomad.HostVolumes.Producer[0].Source = "other"
		},
		"volume order": func(cluster *IOProfileDeployment) {
			volumes := cluster.Nomad.HostVolumes.Explorer
			volumes[0], volumes[1] = volumes[1], volumes[0]
		},
	}
	for name, mutate := range volumeTests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared, eligible := cloudIOProfileFixture(t, true)
			mutate(profile.Cluster)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				eligible,
				declared,
			), "declared IO deployment differs")
		})
	}
}

func TestIOProfileDeploymentRequiresEveryNestedField(t *testing.T) {
	t.Parallel()
	paths := [][]string{
		{"aws"}, {"keep_running"}, {"minimun_storage"}, {"nomad"},
		{"aws", "instance_type"}, {"aws", "use_public_routing"},
		{"aws", "instance_type", "explorer"},
		{"aws", "instance_type", "producer"},
		{"minimun_storage", "explorer"},
		{"minimun_storage", "producer"},
		{"nomad", "class"}, {"nomad", "fetch_logs_ssh"},
		{"nomad", "host_volumes"}, {"nomad", "namespace"},
		{"nomad", "resources"},
		{"nomad", "host_volumes", "explorer"},
		{"nomad", "host_volumes", "producer"},
		{"nomad", "resources", "explorer"},
		{"nomad", "resources", "producer"},
		{"nomad", "resources", "explorer", "cores"},
		{"nomad", "resources", "explorer", "memory"},
		{"nomad", "resources", "explorer", "memory_max"},
		{"nomad", "resources", "producer", "cores"},
		{"nomad", "resources", "producer", "memory"},
		{"nomad", "resources", "producer", "memory_max"},
	}
	for _, path := range paths {
		t.Run(strings.Join(path, "/"), func(t *testing.T) {
			t.Parallel()
			document := deploymentJSONFixture(true)
			if path[0] == "minimun_storage" {
				document = deploymentJSONFixture(false)
			}
			parent := document
			for _, name := range path[:len(path)-1] {
				parent = parent[name].(map[string]any)
			}
			delete(parent, path[len(path)-1])
			raw, err := json.Marshal(document)
			require.NoError(t, err)
			var deployment IOProfileDeployment
			require.Error(t, json.Unmarshal(raw, &deployment))
		})
	}
	for _, role := range []string{"explorer", "producer"} {
		for _, field := range []string{"destination", "read_only", "source"} {
			role, field := role, field
			t.Run("nomad/host_volumes/"+role+"/"+field, func(t *testing.T) {
				t.Parallel()
				document := deploymentJSONFixture(true)
				nomad := document["nomad"].(map[string]any)
				hostVolumes := nomad["host_volumes"].(map[string]any)
				volumes := hostVolumes[role].([]any)
				delete(volumes[0].(map[string]any), field)
				raw, err := json.Marshal(document)
				require.NoError(t, err)
				var deployment IOProfileDeployment
				require.Error(t, json.Unmarshal(raw, &deployment))
			})
		}
	}
}

func TestIOProfileDeploymentPreservesNullableRoleValues(t *testing.T) {
	t.Parallel()
	storageDocument := deploymentJSONFixture(false)
	storage := storageDocument["minimun_storage"].(map[string]any)
	storage["explorer"] = nil
	raw, err := json.Marshal(storageDocument)
	require.NoError(t, err)
	var deployment IOProfileDeployment
	require.NoError(t, json.Unmarshal(raw, &deployment))
	require.Nil(t, deployment.MinimumStorage.Explorer)
	require.NotNil(t, deployment.MinimumStorage.Producer)

	volumeDocument := deploymentJSONFixture(true)
	nomad := volumeDocument["nomad"].(map[string]any)
	volumes := nomad["host_volumes"].(map[string]any)
	volumes["explorer"] = nil
	volumes["producer"] = []any{}
	raw, err = json.Marshal(volumeDocument)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &deployment))
	require.Nil(t, deployment.Nomad.HostVolumes.Explorer)
	require.NotNil(t, deployment.Nomad.HostVolumes.Producer)
	require.Empty(t, deployment.Nomad.HostVolumes.Producer)
}

func TestIOProfileResolutionRequiresResolvedP2P(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		mutate    func(map[string]any)
		wantError string
	}{
		"missing": {
			mutate: func(document map[string]any) {
				delete(document["node"].(map[string]any), "verbatim")
			},
			wantError: "resolved IO profile EnableP2P is missing",
		},
		"false": {
			mutate: func(document map[string]any) {
				document["node"].(map[string]any)["verbatim"] = map[string]any{
					"EnableP2P": false,
				}
			},
			wantError: "resolved IO profile EnableP2P must be true",
		},
		"malformed": {
			mutate: func(document map[string]any) {
				document["node"].(map[string]any)["verbatim"] = map[string]any{
					"EnableP2P": "true",
				}
			},
			wantError: "decoding resolved IO profile",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			path := profile.Inputs["resolved-profile"].Path
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			test.mutate(document)
			raw, err = json.Marshal(document)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, raw, 0o600))
			digest, err := FileSHA256(path)
			require.NoError(t, err)
			declared[path] = digest
			for key, input := range profile.Inputs {
				if input.Path == path {
					input.SHA256 = digest
					profile.Inputs[key] = input
				}
			}
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), test.wantError)
		})
	}

	profile, declared := ioProfileFixture(t)
	profile.EnableP2P = false
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "declared IO EnableP2P differs from the resolved profile")
}

func TestIOProfileResolutionRequiresCompleteReferenceNodeSettings(
	t *testing.T,
) {
	t.Parallel()
	tests := map[string]struct {
		field     string
		malformed any
	}{
		"UTxO LSMT":          {field: "utxo_lsmt", malformed: "false"},
		"SSD directory":      {field: "ssd_directory", malformed: 1},
		"trace forwarding":   {field: "tracer", malformed: "false"},
		"tracing backend":    {field: "tracing_backend", malformed: true},
		"RTS flags override": {field: "rts_flags_override", malformed: "none"},
		"heap limit":         {field: "heap_limit", malformed: "1024"},
	}
	for name, test := range tests {
		t.Run(name+" missing", func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			rewriteIOProfileFixture(
				t,
				&profile,
				declared,
				func(document map[string]any) {
					delete(document["node"].(map[string]any), test.field)
				},
			)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "resolved IO profile lacks complete reference node settings")
		})
		t.Run(name+" malformed", func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			rewriteIOProfileFixture(
				t,
				&profile,
				declared,
				func(document map[string]any) {
					document["node"].(map[string]any)[test.field] =
						test.malformed
				},
			)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "decoding resolved IO profile")
		})
	}
}

func TestIOProfileResolutionRequiresCompleteDeclaredReferenceNodeSettings(
	t *testing.T,
) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	raw, err := json.Marshal(profile)
	require.NoError(t, err)
	var complete IOProfileResolution
	require.NoError(t, json.Unmarshal(raw, &complete))
	require.NoError(t, complete.Validate(
		complete.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	fields := []string{
		"utxo_lsmt",
		"ssd_directory",
		"trace_forwarding",
		"tracing_backend",
		"rts_flags_override",
		"heap_limit",
	}
	for _, field := range fields {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			raw, err := json.Marshal(profile)
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			delete(
				document["reference_node"].(map[string]any),
				field,
			)
			raw, err = json.Marshal(document)
			require.NoError(t, err)
			var decoded IOProfileResolution
			require.NoError(t, json.Unmarshal(raw, &decoded))
			err = decoded.Validate(
				decoded.MeasurementNS,
				[]string{"node-0"},
				declared,
			)
			if err == nil || !strings.Contains(
				err.Error(),
				"declared IO reference node lacks "+field,
			) {
				t.Fatalf(
					"omitted declared reference node field %s was not rejected: %v",
					field,
					err,
				)
			}
		})
	}
}

func TestIOProfileResolutionDeclaredReferenceNodeNullability(t *testing.T) {
	t.Parallel()
	tests := map[string]bool{
		"utxo_lsmt":          false,
		"ssd_directory":      true,
		"trace_forwarding":   false,
		"tracing_backend":    false,
		"rts_flags_override": false,
		"heap_limit":         true,
	}
	for field, nullable := range tests {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			raw, err := json.Marshal(profile)
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			document["reference_node"].(map[string]any)[field] = nil
			raw, err = json.Marshal(document)
			require.NoError(t, err)
			var decoded IOProfileResolution
			err = json.Unmarshal(raw, &decoded)
			if !nullable {
				require.ErrorContains(
					t,
					err,
					"declared IO reference node "+field+" must not be null",
				)
				return
			}
			require.NoError(t, err)
			require.NoError(t, decoded.Validate(
				decoded.MeasurementNS,
				[]string{"node-0"},
				declared,
			))
		})
	}
}

func TestIOProfileResolutionRejectsReferenceNodeMismatch(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*IOProfileReferenceNode){
		"UTxO LSMT": func(node *IOProfileReferenceNode) {
			node.UTxOLSMT = true
		},
		"SSD directory": func(node *IOProfileReferenceNode) {
			value := "reference-ledger"
			node.SSDDirectory = &value
		},
		"trace forwarding": func(node *IOProfileReferenceNode) {
			node.TraceForwarding = false
		},
		"tracing backend": func(node *IOProfileReferenceNode) {
			node.TracingBackend = "other"
		},
		"RTS flags override": func(node *IOProfileReferenceNode) {
			node.RTSFlagsOverride = []string{"-N2"}
		},
		"heap limit": func(node *IOProfileReferenceNode) {
			value := uint64(1024)
			node.HeapLimit = &value
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			mutate(&profile.ReferenceNode)
			err := profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			)
			if err == nil || !strings.Contains(
				err.Error(),
				"declared IO reference node settings differ",
			) {
				t.Fatalf("reference node mismatch was not rejected: %v", err)
			}
		})
	}
}

func TestIOProfileResolutionRejectsUnsupportedReferenceNodeSettings(
	t *testing.T,
) {
	t.Parallel()
	tests := map[string]struct {
		mutateDeclared func(*IOProfileReferenceNode)
		mutateResolved func(map[string]any)
		wantError      string
	}{
		"UTxO LSMT": {
			mutateDeclared: func(node *IOProfileReferenceNode) {
				node.UTxOLSMT = true
			},
			mutateResolved: func(node map[string]any) {
				node["utxo_lsmt"] = true
			},
			wantError: "LSMT UTxO storage does not apply to Dingo",
		},
		"SSD directory": {
			mutateDeclared: func(node *IOProfileReferenceNode) {
				value := "reference-ledger"
				node.SSDDirectory = &value
			},
			mutateResolved: func(node map[string]any) {
				node["ssd_directory"] = "reference-ledger"
			},
			wantError: "SSD placement does not apply to Dingo",
		},
		"RTS flags override": {
			mutateDeclared: func(node *IOProfileReferenceNode) {
				node.RTSFlagsOverride = []string{"-N2"}
			},
			mutateResolved: func(node map[string]any) {
				node["rts_flags_override"] = []string{"-N2"}
			},
			wantError: "GHC RTS options do not apply to Dingo",
		},
		"heap limit": {
			mutateDeclared: func(node *IOProfileReferenceNode) {
				value := uint64(1024)
				node.HeapLimit = &value
			},
			mutateResolved: func(node map[string]any) {
				node["heap_limit"] = 1024
			},
			wantError: "GHC heap limits do not apply to Dingo",
		},
		"tracing backend": {
			mutateDeclared: func(node *IOProfileReferenceNode) {
				node.TracingBackend = "other"
			},
			mutateResolved: func(node map[string]any) {
				node["tracing_backend"] = "other"
			},
			wantError: "requires the trace-dispatcher backend",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			test.mutateDeclared(&profile.ReferenceNode)
			rewriteIOProfileFixture(
				t,
				&profile,
				declared,
				func(document map[string]any) {
					test.mutateResolved(document["node"].(map[string]any))
				},
			)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), test.wantError)
		})
	}
}

func TestIOProfileResolutionPinsResolvedScenario(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name             string
		declaredScenario string
		resolvedScenario string
		omitResolved     bool
		wantError        string
	}{
		{
			name:             "resolved scenario differs",
			declaredScenario: "fixed-loaded",
			resolvedScenario: "idle",
			wantError:        "resolved IO scenario differs from the profile catalog",
		},
		{
			name:             "declared scenario missing",
			resolvedScenario: "fixed-loaded",
			wantError:        "declared IO profile scenario is missing",
		},
		{
			name:             "declared scenario unknown",
			declaredScenario: "loading",
			resolvedScenario: "fixed-loaded",
			wantError:        "declared IO profile scenario \"loading\" is unknown",
		},
		{
			name:             "resolved scenario missing",
			declaredScenario: "fixed-loaded",
			omitResolved:     true,
			wantError:        "resolved IO profile scenario is missing",
		},
		{
			name:             "resolved scenario unknown",
			declaredScenario: "fixed-loaded",
			resolvedScenario: "loading",
			wantError:        "resolved IO profile scenario \"loading\" is unknown",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			profile.Scenario = test.declaredScenario
			path := profile.Inputs["resolved-profile"].Path
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			if test.omitResolved {
				delete(document, "scenario")
			} else {
				document["scenario"] = test.resolvedScenario
			}
			raw, err = json.Marshal(document)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, raw, 0o600))
			digest, err := FileSHA256(path)
			require.NoError(t, err)
			declared[path] = digest
			for name, input := range profile.Inputs {
				if input.Path == path {
					input.SHA256 = digest
					profile.Inputs[name] = input
				}
			}
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), test.wantError)
		})
	}
}

func TestIOProfileResolutionCannotReclassifyCatalogScenario(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"chainsync", "idle"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			profile.Scenario = scenario
			rewriteIOProfileFixture(
				t,
				&profile,
				declared,
				func(document map[string]any) {
					document["scenario"] = scenario
				},
			)
			require.ErrorContains(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "declared IO scenario differs from the profile catalog")
		})
	}
}

func TestIOProfileResolutionPinsResolvedTopology(t *testing.T) {
	profile, declared := ioProfileFixture(t)
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	changes := map[string]func(*IOProfileTopology){
		"location": func(topology *IOProfileTopology) {
			topology.Locations[0] = "eu-central-1"
		},
		"shape": func(topology *IOProfileTopology) {
			topology.Kind = "torus"
		},
		"host count": func(topology *IOProfileTopology) {
			topology.Hosts++
		},
		"pool host count": func(topology *IOProfileTopology) {
			topology.PoolHosts++
		},
		"pool count": func(topology *IOProfileTopology) {
			topology.Pools++
		},
		"proxy": func(topology *IOProfileTopology) {
			topology.WithProxy = true
		},
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			changed := profile
			changed.Topology.Locations = append(
				[]string(nil),
				profile.Topology.Locations...,
			)
			change(&changed.Topology)
			require.ErrorContains(t, changed.Validate(
				changed.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "topology differs from the resolved profile")
		})
	}
}

func TestIOProfileResolutionRequiresCompletePinnedInputsAndSettings(
	t *testing.T,
) {
	profile, declared := ioProfileFixture(t)
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0", "node-1"},
		declared,
	), "measured node count differs")
	delete(profile.Inputs, "filters")
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "lacks filters applicability")
}

func TestIOProfileResolutionRejectsUnattestedOrChangedArtifacts(t *testing.T) {
	profile, declared := ioProfileFixture(t)
	input := profile.Inputs["dataset"]
	input.SHA256 = "different"
	profile.Inputs["dataset"] = input
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "not a declared process input")

	profile, declared = ioProfileFixture(t)
	input = profile.Inputs["dataset"]
	require.NoError(t, os.WriteFile(input.Path, []byte("changed"), 0o600))
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "digest mismatch")
}

func TestIOProfileResolutionPreservesApplicabilityAndEffectiveSettings(
	t *testing.T,
) {
	profile, declared := ioProfileFixture(t)
	profile.Inputs["generator"] = IOProfileInput{
		Disposition: "not-applicable",
		Reason:      "profile has no transaction workload",
	}
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "fixed-loaded IO profile requires a generator artifact")

	profile, declared = ioProfileFixture(t)
	settings := profile.NodeSettings["node-0"]
	settings.TransactionSubmissionStartupNS = nil
	profile.NodeSettings["node-0"] = settings
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	profile, declared = ioProfileFixture(t)
	settings = profile.NodeSettings["node-0"]
	settings.RuntimeOptions = nil
	profile.NodeSettings["node-0"] = settings
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "incomplete effective node settings")

	profile, declared = ioProfileFixture(t)
	profile.Inputs["resolved-profile"] = IOProfileInput{
		Disposition: "not-applicable",
		Reason:      "missing resolved profile",
	}
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "must be an artifact")
}

func TestIOProfileResolutionIgnoresIdleGeneratorDefaults(t *testing.T) {
	t.Parallel()
	profile, resolved, contract := nonGeneratorIOScenarioFixture(
		t,
		"idle",
		func(*ioResolvedProfile) {},
	)
	require.NoError(t, profile.validateScenarioResolution(resolved, contract))

	generatorInput := profile.Inputs["generator"]
	profile.Inputs["generator"] = IOProfileInput{Disposition: "artifact"}
	require.ErrorContains(t, profile.validateScenarioResolution(
		resolved,
		contract,
	), "requires generator input to be not applicable")
	profile.Inputs["generator"] = generatorInput

	profile.Generator.TransactionCount = 1
	require.ErrorContains(t, profile.validateScenarioResolution(
		resolved,
		contract,
	), "must declare a zero generator workload")
	profile.Generator = IOProfileGenerator{}

	profile.Plutus = &IOProfilePlutus{Type: "unexpected"}
	require.ErrorContains(t, profile.validateScenarioResolution(
		resolved,
		contract,
	), "must not declare a Plutus workload")
}

func TestIOProfileResolutionRetainsChainsyncTarget(t *testing.T) {
	t.Parallel()
	profile, resolved, contract := nonGeneratorIOScenarioFixture(
		t,
		"chainsync",
		func(resolved *ioResolvedProfile) {
			target := json.Number("42")
			shutdown := json.Number("42")
			resolved.Node.ShutdownOnSlotSynced = &target
			resolved.Derived.ShutdownTime = &shutdown
		},
	)
	target := uint64(42)
	shutdownTime := int64(42 * time.Second)
	profile.Lifecycle.ShutdownOnSlotSynced = &target
	profile.Lifecycle.ShutdownTimeNS = &shutdownTime
	require.NoError(t, profile.validateScenarioResolution(resolved, contract))
}

func TestIOProfileResolutionRejectsIdleTermination(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*ioResolvedProfile){
		"slot target": func(resolved *ioResolvedProfile) {
			value := json.Number("42")
			resolved.Node.ShutdownOnSlotSynced = &value
		},
		"block target": func(resolved *ioResolvedProfile) {
			value := json.Number("1")
			resolved.Node.ShutdownOnBlockSynced = ioNullableNumber{
				present: true,
				value:   &value,
			}
		},
		"shutdown time": func(resolved *ioResolvedProfile) {
			value := json.Number("42")
			resolved.Derived.ShutdownTime = &value
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, resolved, contract := nonGeneratorIOScenarioFixture(
				t,
				"idle",
				func(resolved *ioResolvedProfile) {
					mutate(resolved)
				},
			)
			require.ErrorContains(t, profile.validateScenarioResolution(
				resolved,
				contract,
			), "idle IO profile must not declare node shutdown")
		})
	}
}

func TestIOProfileResolutionRequiresOnePositiveChainsyncTarget(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		slot      string
		block     string
		wantError string
	}{
		"missing": {
			wantError: "requires exactly one node shutdown target",
		},
		"zero": {
			slot:      "0",
			wantError: "node shutdown target must be positive",
		},
		"multiple": {
			slot: "42", block: "1",
			wantError: "requires exactly one node shutdown target",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, resolved, contract := nonGeneratorIOScenarioFixture(
				t,
				"chainsync",
				func(resolved *ioResolvedProfile) {
					if test.slot != "" {
						value := json.Number(test.slot)
						resolved.Node.ShutdownOnSlotSynced = &value
					}
					if test.block != "" {
						value := json.Number(test.block)
						resolved.Node.ShutdownOnBlockSynced = ioNullableNumber{
							present: true,
							value:   &value,
						}
					}
				},
			)
			require.ErrorContains(t, profile.validateScenarioResolution(
				resolved,
				contract,
			), test.wantError)
		})
	}
}

func TestIOProfileResolutionRejectsTracerOnlyProfile(t *testing.T) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	profile.Name = "tracer-only"
	profile.Family = "profilesTracerOnly"
	profile.Scenario = "tracer-only"
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "tracer-only scenario has no measured node process")
}

func TestIOProfileResolutionBindsWorkBenchSnapshotSchedule(t *testing.T) {
	profile, declared := ioProfileFixture(t)
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	settings := profile.NodeSettings["node-0"]
	settings.SnapshotIntervalSlots++
	profile.NodeSettings["node-0"] = settings
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "resolved snapshot policy")
}

func TestResolvedSnapshotPolicyRoundsWorkbenchSecondsToSlots(t *testing.T) {
	t.Parallel()
	interval := json.Number("2")
	offset := json.Number("0")
	resolved := ioResolvedProfile{}
	resolved.Node.SnapshotInterval = &interval
	resolved.Node.SnapshotOffset = &offset
	policy, err := resolved.snapshotPolicy(750_000_000)
	require.NoError(t, err)
	require.Equal(t, IOProfileSnapshotPolicy{
		Mode: IOProfileSnapshotsScheduled, IntervalSlots: 3, Retention: 2,
	}, policy)
}

func TestResolvedSnapshotPolicyPreservesDisabledInterval(t *testing.T) {
	t.Parallel()
	interval := json.Number("0")
	resolved := ioResolvedProfile{}
	resolved.Node.SnapshotInterval = &interval
	policy, err := resolved.snapshotPolicy(int64(time.Second))
	require.NoError(t, err)
	require.Equal(t, IOProfileSnapshotPolicy{
		Mode: IOProfileSnapshotsDisabled,
	}, policy)
}

func TestIOProfileResolutionMatchesMeasuredPopulationAndDuration(t *testing.T) {
	profile, declared := ioProfileFixture(t)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS+1,
		[]string{"node-0"},
		declared,
	), "duration differs")
	profile.MeasurementNS++
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "resolved generator duration")
	profile, declared = ioProfileFixture(t)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0", "node-1"},
		declared,
	), "measured node count differs")
	delete(profile.NodeSettings, "node-0")
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "lacks effective settings for node-0")
	profile, declared = ioProfileFixture(t)

	profile.SourceRevision = "main"
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "unknown or unpinned")
}

func TestIOProfileResolutionPinsResolvedLifecycle(t *testing.T) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	changes := map[string]func(*IOProfileLifecycle){
		"generator epochs":   func(l *IOProfileLifecycle) { l.GeneratorEpochs++ },
		"generator duration": func(l *IOProfileLifecycle) { l.GeneratorDurationNS++ },
		"initial cooldown":   func(l *IOProfileLifecycle) { l.InitCooldownNS++ },
		"shutdown slot": func(l *IOProfileLifecycle) {
			value := uint64(61)
			l.ShutdownOnSlotSynced = &value
		},
		"shutdown block": func(l *IOProfileLifecycle) {
			value := uint64(1)
			l.ShutdownOnBlockSynced = &value
		},
		"shutdown time": func(l *IOProfileLifecycle) {
			value := int64(60_000_000_001)
			l.ShutdownTimeNS = &value
		},
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			candidate := profile
			change(&candidate.Lifecycle)
			require.ErrorContains(t, candidate.Validate(
				candidate.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "lifecycle differs")
		})
	}
}

func TestIOProfileResolutionPinsResolvedPlutusWorkload(t *testing.T) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	path := profile.Inputs["resolved-profile"].Path
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, json.Unmarshal(raw, &document))
	document["name"] = "plutuscall-loop"
	generator := document["generator"].(map[string]any)
	generator["tps"] = 0.40
	generator["inputs_per_tx"] = 1
	generator["outputs_per_tx"] = 1
	generator["tx_fee"] = 1_415_000
	generator["tx_count"] = 24
	generator["plutus"] = map[string]any{
		"type": "LimitSaturationLoop", "script": "Loop",
		"redeemer": map[string]any{"int": 1_000_000},
	}
	raw, err = json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	digest, err := FileSHA256(path)
	require.NoError(t, err)
	declared[path] = digest
	for name, input := range profile.Inputs {
		if input.Path == path {
			input.SHA256 = digest
			profile.Inputs[name] = input
		}
	}
	profile.Name = "plutuscall-loop"
	profile.Family = "profilesPlutuscall"
	profile.Generator = IOProfileGenerator{
		TransactionsPerSecond: "2/5", TransactionCount: 24,
		InputsPerTx: 1, OutputsPerTx: 1, FeeLovelace: 1_415_000,
		MinimumUTxOLovelace: 10_000_000, AddTxSize: 100, TTL: 1_000_000,
	}
	profile.Plutus = &IOProfilePlutus{
		Type: "LimitSaturationLoop", Script: "Loop",
		Redeemer:              json.RawMessage(`{"int":1000000}`),
		TransactionsPerSecond: "2/5", TransactionCount: 24,
		InputsPerTx: 1, OutputsPerTx: 1, FeeLovelace: 1_415_000,
	}
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	candidate := profile
	changed := *profile.Plutus
	changed.Script = "different"
	candidate.Plutus = &changed
	require.ErrorContains(t, candidate.Validate(
		candidate.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "Plutus workload differs")

	rewriteIOProfileTopologyFixture(
		t,
		&profile,
		declared,
		func(document *ioTopologyTestDocument) {
			document.CoreNodes[0].Name = "other"
		},
	)
	require.ErrorContains(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	), "unexpected node identity")
}

func TestIOProfilePlutusBindsCalibratedBudget(t *testing.T) {
	t.Parallel()
	budget := decodedPlutusBudgetFixture(t)
	for _, test := range []struct {
		plutusType string
		strategy   string
		target     PlutusExecutionUnits
		messageID  string
		message    string
	}{
		{
			plutusType: "LimitSaturationLoop",
			strategy:   `{"tag":"TargetTxExpenditure"}`,
			target:     budget.BudgetPerTx,
			messageID:  "txbudget",
			message:    "maxing out loops for tx budget was indicated",
		},
		{
			plutusType: "LimitTxPerBlock_8",
			strategy:   `{"contents":8,"tag":"TargetTxsPerBlock"}`,
			target: PlutusExecutionUnits{
				Memory: 7_750_000, Steps: 2_500_000_000,
			},
			messageID: "txperblock_8",
			message:   "a fixed 8 txs per block was specified",
		},
		{
			plutusType: "LimitTxPerBlock_4",
			strategy:   `{"contents":4,"tag":"TargetTxsPerBlock"}`,
			target: PlutusExecutionUnits{
				Memory: 14_000_000, Steps: 5_000_000_000,
			},
			messageID: "txperblock_4",
			message:   "a fixed 4 txs per block was specified",
		},
	} {
		t.Run(test.plutusType, func(t *testing.T) {
			t.Parallel()
			profile := IOProfilePlutus{
				Type: test.plutusType, Script: "Loop",
				Redeemer: json.RawMessage(`{"int":1000000}`),
			}
			candidate := budget.clone()
			candidate.BudgetStrategy = json.RawMessage(test.strategy)
			candidate.BudgetTarget = test.target
			candidate.MessageID = test.messageID
			candidate.MessageStrategy = &test.message
			require.NoError(t, profile.ValidateBudget(candidate))
		})
	}
	profile := IOProfilePlutus{
		Type: "LimitSaturationLoop", Script: "Loop",
		Redeemer: json.RawMessage(`{"int":1000000}`),
	}

	changed := budget.clone()
	changed.ScriptID = "fallback: EcdsaSecp256k1Loop.plutus"
	require.ErrorContains(t, profile.ValidateBudget(changed), "script differs")

	changed = budget.clone()
	changed.ScriptArgRedeemer = json.RawMessage(`{"int":1003776}`)
	require.ErrorContains(
		t,
		profile.ValidateBudget(changed),
		"redeemer differs",
	)

	changed = budget.clone()
	changed.BudgetStrategy = json.RawMessage(
		`{"contents":8,"tag":"TargetTxsPerBlock"}`,
	)
	require.ErrorContains(
		t,
		profile.ValidateBudget(changed),
		"strategy differs",
	)
}

func TestResolveIOProfilePlutusBudgetPinsAllProfiles(t *testing.T) {
	t.Parallel()
	type budgetCase struct {
		name       string
		plutusType string
		script     string
		language   string
		protocol   uint64
		block      PlutusExecutionUnits
		tx         PlutusExecutionUnits
		target     PlutusExecutionUnits
	}
	standardBlock := PlutusExecutionUnits{
		Memory: 62_000_000,
		Steps:  20_000_000_000,
	}
	standardTx := PlutusExecutionUnits{
		Memory: 14_000_000,
		Steps:  10_000_000_000,
	}
	standardEight := PlutusExecutionUnits{
		Memory: 7_750_000,
		Steps:  2_500_000_000,
	}
	stepEight := PlutusExecutionUnits{Memory: 7_750_000, Steps: 5_000_000_000}
	pv11Block := PlutusExecutionUnits{Memory: 72_000_000, Steps: 20_000_000_000}
	pv11Tx := PlutusExecutionUnits{Memory: 16_500_000, Steps: 10_000_000_000}
	pv11Four := PlutusExecutionUnits{Memory: 16_500_000, Steps: 5_000_000_000}
	tests := []budgetCase{
		{
			"plutuscall-loop",
			"LimitSaturationLoop",
			"Loop",
			"PlutusV1",
			10,
			standardBlock,
			standardTx,
			standardTx,
		},
		{
			"plutuscall-loop-memx2", "LimitSaturationLoop", "Loop", "PlutusV1", 10,
			PlutusExecutionUnits{Memory: 124_000_000, Steps: 27_500_804_996},
			PlutusExecutionUnits{Memory: 31_000_000, Steps: 10_000_000_000},
			PlutusExecutionUnits{Memory: 31_000_000, Steps: 10_000_000_000},
		},
		{
			"plutuscall-secp-ecdsa",
			"LimitTxPerBlock_8",
			"EcdsaSecp256k1Loop",
			"PlutusV2",
			10,
			standardBlock,
			standardTx,
			standardEight,
		},
		{
			"plutuscall-secp-ecdsa-stepx2", "LimitTxPerBlock_8", "EcdsaSecp256k1Loop", "PlutusV2", 10,
			PlutusExecutionUnits{
				Memory: 62_000_000,
				Steps:  40_000_000_000,
			}, standardTx, stepEight,
		},
		{
			"plutuscall-secp-schnorr",
			"LimitTxPerBlock_8",
			"SchnorrSecp256k1Loop",
			"PlutusV2",
			10,
			standardBlock,
			standardTx,
			standardEight,
		},
		{
			"plutuscall-secp-schnorr-stepx2", "LimitTxPerBlock_8", "SchnorrSecp256k1Loop", "PlutusV2", 10,
			PlutusExecutionUnits{
				Memory: 62_000_000,
				Steps:  40_000_000_000,
			}, standardTx, stepEight,
		},
		{
			"plutuscall-volt-loop",
			"LimitSaturationLoop",
			"Loop",
			"PlutusV1",
			10,
			standardBlock,
			standardTx,
			standardTx,
		},
		{
			"plutuscall-volt-blst",
			"LimitTxPerBlock_8",
			"HashOntoG2AndAdd",
			"PlutusV3",
			10,
			standardBlock,
			standardTx,
			standardEight,
		},
		{
			"plutuscall-volt-ripemd",
			"LimitTxPerBlock_8",
			"Ripemd160",
			"PlutusV3",
			10,
			standardBlock,
			standardTx,
			standardEight,
		},
		{
			"plutuscall-voltv11-ripemd",
			"LimitTxPerBlock_4",
			"Ripemd160",
			"PlutusV3",
			11,
			pv11Block,
			pv11Tx,
			pv11Four,
		},
		{
			"plutuscall-voltv11-schnorrv3",
			"LimitTxPerBlock_4",
			"SchnorrSecp256k1LoopV3",
			"PlutusV3",
			11,
			pv11Block,
			pv11Tx,
			pv11Four,
		},
		{
			"plutuscall-voltv11-mscalmul",
			"LimitTxPerBlock_4",
			"MultiScalarMulG1",
			"PlutusV3",
			11,
			pv11Block,
			pv11Tx,
			pv11Four,
		},
		{
			"plutuscall-voltv11-expmod",
			"LimitTxPerBlock_4",
			"ExpModInteger",
			"PlutusV3",
			11,
			pv11Block,
			pv11Tx,
			pv11Four,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			write := func(name string, value any) IOProfileInput {
				t.Helper()
				raw, err := json.Marshal(value)
				require.NoError(t, err)
				path := filepath.Join(directory, name)
				require.NoError(t, os.WriteFile(path, raw, 0o600))
				digest, err := FileSHA256(path)
				require.NoError(t, err)
				return IOProfileInput{
					Disposition: "artifact", Path: path, SHA256: digest,
				}
			}
			units := func(value PlutusExecutionUnits) map[string]uint64 {
				return map[string]uint64{
					"exUnitsMem": value.Memory, "exUnitsSteps": value.Steps,
				}
			}
			makeModel := func(length int, offset int64) []int64 {
				values := make([]int64, length)
				for i := range values {
					values[i] = int64(i) + offset
				}
				return values
			}
			v1Base := makeModel(166, 100)
			v2Length, v3Length := 175, 297
			if test.protocol == 11 {
				v2Length, v3Length = 332, 350
			}
			v2 := makeModel(v2Length, 200)
			v3 := makeModel(v3Length, 300)
			v1Map := make(map[string]int64, len(v1Base))
			v1Names := lang.GetParamNamesForVersion(lang.LanguageVersionV1)
			require.GreaterOrEqual(t, len(v1Names), len(v1Base))
			for i, value := range v1Base {
				v1Map[v1Names[i]] = value
			}
			extraModels := map[string][]int64{
				"PlutusV2": v2, "PlutusV3": v3,
			}
			protocolModels := map[string][]int64{
				"PlutusV1": v1Base, "PlutusV2": v2, "PlutusV3": v3,
			}
			if test.protocol == 11 {
				v1PV11 := makeModel(332, 400)
				extraModels["PlutusV1"] = v1PV11
				protocolModels["PlutusV1"] = v1PV11
			}
			resolved := write("resolved-profile.json", map[string]any{
				"name": test.name,
				"genesis": map[string]any{
					"shelley": map[string]any{"protocolParams": map[string]any{
						"protocolVersion": map[string]uint64{
							"major": test.protocol,
							"minor": 0,
						},
					}},
					"alonzo": map[string]any{
						"maxBlockExUnits": units(test.block),
						"maxTxExUnits":    units(test.tx),
						"costModels":      map[string]any{"PlutusV1": v1Map},
						"extraConfig": map[string]any{
							"costModels": extraModels,
						},
					},
					"conway": map[string]any{"plutusV3CostModel": v3[:251]},
				},
				"generator": map[string]any{
					"tps": 0.4, "tx_count": 900,
					"inputs_per_tx": 1, "outputs_per_tx": 1,
					"tx_fee": 1_415_000, "add_tx_size": 100,
					"plutus": map[string]any{
						"type": test.plutusType, "script": test.script,
						"redeemer": map[string]any{"int": 1_000_000},
					},
				},
			})
			protocol := write("protocol-parameters.json", map[string]any{
				"protocolVersion": map[string]uint64{
					"major": test.protocol,
					"minor": 0,
				},
				"costModels": protocolModels,
				"maxBlockExecutionUnits": map[string]uint64{
					"memory": test.block.Memory, "steps": test.block.Steps,
				},
				"maxTxExecutionUnits": map[string]uint64{
					"memory": test.tx.Memory, "steps": test.tx.Steps,
				},
			})
			plutus := &IOProfilePlutus{
				Type: test.plutusType, Script: test.script,
				Redeemer:              json.RawMessage(`{"int":1000000}`),
				TransactionsPerSecond: "2/5", TransactionCount: 900,
				InputsPerTx: 1, OutputsPerTx: 1, FeeLovelace: 1_415_000,
			}
			profile := IOProfileResolution{
				SourceRevision: IOProfileSourceRevision,
				Name:           test.name,
				Plutus:         plutus,
				Inputs: map[string]IOProfileInput{
					"resolved-profile":    resolved,
					"protocol-parameters": protocol,
				},
			}
			got, err := ResolveIOProfilePlutusBudget(profile)
			require.NoError(t, err)
			require.Equal(t, test.block, got.BudgetPerBlock)
			require.Equal(t, test.tx, got.BudgetPerTx)
			require.Equal(t, test.tx, got.BudgetPerTxInput)
			require.Equal(t, test.target, got.BudgetTarget)
			require.Equal(t, protocol.SHA256, got.ProtocolParametersSHA256)
			require.Equal(t, test.protocol, got.ProtocolVersionMajor)
			require.Zero(t, got.ProtocolVersionMinor)
			require.Equal(t, test.language, got.CostModelLanguage)
			modelDigest, err := plutusCostModelSHA256(
				protocolModels[test.language],
			)
			require.NoError(t, err)
			require.Equal(t, modelDigest, got.CostModelSHA256)
			if test.plutusType == "LimitSaturationLoop" {
				require.JSONEq(
					t,
					`{"tag":"TargetTxExpenditure"}`,
					string(got.BudgetStrategy),
				)
			} else {
				contents := 8
				if test.plutusType == "LimitTxPerBlock_4" {
					contents = 4
				}
				require.JSONEq(t, `{"tag":"TargetTxsPerBlock","contents":`+strconv.Itoa(contents)+`}`, string(got.BudgetStrategy))
			}

			mismatchedProtocol := write(
				"protocol-parameters-mismatch.json",
				map[string]any{
					"protocolVersion": map[string]uint64{
						"major": test.protocol,
						"minor": 0,
					},
					"costModels": protocolModels,
					"maxBlockExecutionUnits": map[string]uint64{
						"memory": test.block.Memory + 1, "steps": test.block.Steps,
					},
					"maxTxExecutionUnits": map[string]uint64{
						"memory": test.tx.Memory, "steps": test.tx.Steps,
					},
				},
			)
			profile.Inputs["protocol-parameters"] = mismatchedProtocol
			_, err = ResolveIOProfilePlutusBudget(profile)
			require.ErrorContains(t, err, "differ from the resolved profile")

			versionMismatch := write(
				"protocol-version-mismatch.json",
				map[string]any{
					"protocolVersion": map[string]uint64{
						"major": test.protocol + 1,
						"minor": 0,
					},
					"costModels": protocolModels,
					"maxBlockExecutionUnits": map[string]uint64{
						"memory": test.block.Memory,
						"steps":  test.block.Steps,
					},
					"maxTxExecutionUnits": map[string]uint64{
						"memory": test.tx.Memory,
						"steps":  test.tx.Steps,
					},
				},
			)
			profile.Inputs["protocol-parameters"] = versionMismatch
			_, err = ResolveIOProfilePlutusBudget(profile)
			require.ErrorContains(t, err, "protocol version differs")

			mutatedModels := make(map[string][]int64, len(protocolModels))
			for language, model := range protocolModels {
				mutatedModels[language] = slices.Clone(model)
			}
			mutatedModels[test.language][0]++
			costModelMismatch := write(
				"protocol-cost-model-mismatch.json",
				map[string]any{
					"protocolVersion": map[string]uint64{
						"major": test.protocol,
						"minor": 0,
					},
					"costModels": mutatedModels,
					"maxBlockExecutionUnits": map[string]uint64{
						"memory": test.block.Memory,
						"steps":  test.block.Steps,
					},
					"maxTxExecutionUnits": map[string]uint64{
						"memory": test.tx.Memory,
						"steps":  test.tx.Steps,
					},
				},
			)
			profile.Inputs["protocol-parameters"] = costModelMismatch
			_, err = ResolveIOProfilePlutusBudget(profile)
			require.ErrorContains(t, err, "cost model differs")

			profile.Inputs["protocol-parameters"] = IOProfileInput{}
			_, err = ResolveIOProfilePlutusBudget(profile)
			require.ErrorContains(t, err, "checked protocol parameters")

			profile.Inputs["protocol-parameters"] = protocol
			profile.Plutus = &IOProfilePlutus{Type: "LimitSaturationLoop"}
			_, err = ResolveIOProfilePlutusBudget(profile)
			require.ErrorContains(t, err, "differs from its resolved workload")
		})
	}
}

func TestApplyPlutusProtocolGenesisPinsAllProfiles(t *testing.T) {
	t.Parallel()
	type protocolCase struct {
		name        string
		language    string
		major       uint64
		modelSize   int
		block       PlutusExecutionUnits
		transaction PlutusExecutionUnits
	}
	standardBlock := PlutusExecutionUnits{
		Memory: 62_000_000,
		Steps:  20_000_000_000,
	}
	standardTx := PlutusExecutionUnits{
		Memory: 14_000_000,
		Steps:  10_000_000_000,
	}
	pv11Block := PlutusExecutionUnits{Memory: 72_000_000, Steps: 20_000_000_000}
	pv11Tx := PlutusExecutionUnits{Memory: 16_500_000, Steps: 10_000_000_000}
	tests := []protocolCase{
		{"plutuscall-loop", "PlutusV1", 10, 166, standardBlock, standardTx},
		{
			"plutuscall-loop-memx2",
			"PlutusV1",
			10,
			166,
			PlutusExecutionUnits{Memory: 124_000_000, Steps: 27_500_804_996},
			PlutusExecutionUnits{Memory: 31_000_000, Steps: 10_000_000_000},
		},
		{
			"plutuscall-secp-ecdsa",
			"PlutusV2",
			10,
			175,
			standardBlock,
			standardTx,
		},
		{
			"plutuscall-secp-ecdsa-stepx2",
			"PlutusV2",
			10,
			175,
			PlutusExecutionUnits{Memory: 62_000_000, Steps: 40_000_000_000},
			standardTx,
		},
		{
			"plutuscall-secp-schnorr",
			"PlutusV2",
			10,
			175,
			standardBlock,
			standardTx,
		},
		{
			"plutuscall-secp-schnorr-stepx2",
			"PlutusV2",
			10,
			175,
			PlutusExecutionUnits{Memory: 62_000_000, Steps: 40_000_000_000},
			standardTx,
		},
		{
			"plutuscall-volt-loop",
			"PlutusV1",
			10,
			166,
			standardBlock,
			standardTx,
		},
		{
			"plutuscall-volt-blst",
			"PlutusV3",
			10,
			297,
			standardBlock,
			standardTx,
		},
		{
			"plutuscall-volt-ripemd",
			"PlutusV3",
			10,
			297,
			standardBlock,
			standardTx,
		},
		{"plutuscall-voltv11-ripemd", "PlutusV3", 11, 350, pv11Block, pv11Tx},
		{
			"plutuscall-voltv11-schnorrv3",
			"PlutusV3",
			11,
			350,
			pv11Block,
			pv11Tx,
		},
		{"plutuscall-voltv11-mscalmul", "PlutusV3", 11, 350, pv11Block, pv11Tx},
		{"plutuscall-voltv11-expmod", "PlutusV3", 11, 350, pv11Block, pv11Tx},
	}
	fixtureDir := filepath.Join(
		"..",
		"..",
		"..",
		"..",
		"config",
		"cardano",
		"devnet",
	)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			shelleyPath := filepath.Join(directory, "shelley-genesis.json")
			alonzoPath := filepath.Join(directory, "alonzo-genesis.json")
			shelleyRaw, err := os.ReadFile(
				filepath.Join(fixtureDir, "shelley-genesis.json"),
			)
			require.NoError(t, err)
			var shelleyDocument map[string]any
			require.NoError(t, json.Unmarshal(shelleyRaw, &shelleyDocument))
			shelleyDocument["protocolParams"].(map[string]any)["protocolVersion"] = map[string]uint64{
				"major": test.major,
				"minor": 0,
			}
			shelleyRaw, err = json.MarshalIndent(shelleyDocument, "", "  ")
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(shelleyPath, shelleyRaw, 0o600))
			model := make([]int64, test.modelSize)
			for i := range model {
				model[i] = int64(i + 1)
			}
			baseModel := make([]int64, 166)
			alonzoRaw, err := json.Marshal(map[string]any{
				"lovelacePerUTxOWord":  34482,
				"maxValueSize":         5000,
				"collateralPercentage": 150,
				"maxCollateralInputs":  3,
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
				"costModels": map[string]any{"PlutusV1": baseModel},
			})
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(alonzoPath, alonzoRaw, 0o600))
			digest, err := plutusCostModelSHA256(model)
			require.NoError(t, err)
			protocol := PlutusProtocolConfiguration{
				CostModel: model,
				Expectation: PlutusBudgetExpectation{
					ProtocolParametersSHA256: strings.Repeat("a", 64),
					ProtocolVersionMajor:     test.major,
					CostModelLanguage:        test.language,
					CostModelSHA256:          digest,
					BudgetPerBlock:           test.block,
					BudgetPerTx:              test.transaction,
					BudgetPerTxInput:         test.transaction,
					BudgetTarget:             test.transaction,
					BudgetStrategy: json.RawMessage(
						`{"tag":"TargetTxExpenditure"}`,
					),
				},
			}
			require.NoError(
				t,
				ApplyPlutusProtocolGenesis(shelleyPath, alonzoPath, protocol),
			)
			generatedShelley, err := shelley.NewShelleyGenesisFromFile(
				shelleyPath,
			)
			require.NoError(t, err)
			require.Equal(
				t,
				test.major,
				uint64(
					generatedShelley.ProtocolParameters.ProtocolVersion.Major,
				),
			)
			generatedAlonzo, err := alonzo.NewAlonzoGenesisFromFile(alonzoPath)
			require.NoError(t, err)
			require.Equal(
				t,
				test.block.Memory,
				generatedAlonzo.MaxBlockExUnits.Mem,
			)
			require.Equal(
				t,
				test.block.Steps,
				generatedAlonzo.MaxBlockExUnits.Steps,
			)
			require.Equal(
				t,
				test.transaction.Memory,
				generatedAlonzo.MaxTxExUnits.Mem,
			)
			require.Equal(
				t,
				test.transaction.Steps,
				generatedAlonzo.MaxTxExUnits.Steps,
			)
			require.Equal(
				t,
				model,
				generatedAlonzo.ExtraConfig.CostModels[test.language],
			)

			protocolParams := shelleyDocument["protocolParams"].(map[string]any)
			protocolParams["protocolVersion"] = map[string]uint64{
				"major": test.major + 1, "minor": 0,
			}
			mutatedShelley, err := json.Marshal(shelleyDocument)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(shelleyPath, mutatedShelley, 0o600))
			require.ErrorContains(
				t,
				ValidatePlutusProtocolGenesis(
					shelleyPath,
					alonzoPath,
					protocol,
				),
				"protocol version differs",
			)
			protocolParams["protocolVersion"] = map[string]uint64{
				"major": test.major, "minor": 0,
			}
			mutatedShelley, err = json.Marshal(shelleyDocument)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(shelleyPath, mutatedShelley, 0o600))
			appliedAlonzo, err := os.ReadFile(alonzoPath)
			require.NoError(t, err)
			var alonzoDocument map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(appliedAlonzo, &alonzoDocument))
			var extra map[string]json.RawMessage
			require.NoError(
				t,
				json.Unmarshal(alonzoDocument["extraConfig"], &extra),
			)
			var models map[string][]int64
			require.NoError(t, json.Unmarshal(extra["costModels"], &models))
			models[test.language][0]++
			extra["costModels"], err = json.Marshal(models)
			require.NoError(t, err)
			alonzoDocument["extraConfig"], err = json.Marshal(extra)
			require.NoError(t, err)
			mutatedAlonzo, err := json.Marshal(alonzoDocument)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(alonzoPath, mutatedAlonzo, 0o600))
			require.ErrorContains(
				t,
				ValidatePlutusProtocolGenesis(
					shelleyPath,
					alonzoPath,
					protocol,
				),
				"cost model differs",
			)
		})
	}
}

func TestCalibratedPlutusRedeemerUsesIndependentTraversals(t *testing.T) {
	t.Parallel()
	redeemer, err := calibratedPlutusRedeemer(json.RawMessage(`{
		"constructor": 0,
		"fields": [
			{"int": 1000000},
			{"list": [{"int": 871345174532}, {"int": 987654321}]}
		]
	}`), 3777)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"constructor": 0,
		"fields": [
			{"int": 1003777},
			{"list": [{"int": 1000000}, {"int": 987654321}]}
		]
	}`, string(redeemer))
}

func TestIOProfileResolutionPinsResolvedGeneratorWorkload(t *testing.T) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	changes := map[string]func(*IOProfileGenerator){
		"rate":         func(g *IOProfileGenerator) { g.TransactionsPerSecond = "12" },
		"count":        func(g *IOProfileGenerator) { g.TransactionCount++ },
		"inputs":       func(g *IOProfileGenerator) { g.InputsPerTx++ },
		"outputs":      func(g *IOProfileGenerator) { g.OutputsPerTx++ },
		"fee":          func(g *IOProfileGenerator) { g.FeeLovelace++ },
		"minimum UTxO": func(g *IOProfileGenerator) { g.MinimumUTxOLovelace++ },
		"padding":      func(g *IOProfileGenerator) { g.AddTxSize++ },
		"TTL":          func(g *IOProfileGenerator) { g.TTL++ },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			candidate := profile
			change(&candidate.Generator)
			require.ErrorContains(t, candidate.Validate(
				candidate.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "generator workload differs")
		})
	}
}

func TestIOProfileResolutionPinsResolvedGenesisGeometry(t *testing.T) {
	t.Parallel()
	profile, declared := ioProfileFixture(t)
	require.NoError(t, profile.Validate(
		profile.MeasurementNS,
		[]string{"node-0"},
		declared,
	))

	changes := map[string]func(*IOProfileGenesis){
		"slot duration":          func(g *IOProfileGenesis) { g.SlotDurationNS++ },
		"epoch length":           func(g *IOProfileGenesis) { g.EpochLength++ },
		"active slots":           func(g *IOProfileGenesis) { g.ActiveSlotsCoefficient = "1/10" },
		"security parameter":     func(g *IOProfileGenesis) { g.SecurityParameter++ },
		"genesis keys":           func(g *IOProfileGenesis) { g.GenesisKeys++ },
		"UTxO keys":              func(g *IOProfileGenesis) { g.UTxOKeys++ },
		"per-pool balance":       func(g *IOProfileGenesis) { g.PerPoolBalance++ },
		"delegated supply":       func(g *IOProfileGenesis) { g.DelegatedSupply++ },
		"funds balance":          func(g *IOProfileGenesis) { g.FundsBalance++ },
		"total supply":           func(g *IOProfileGenesis) { g.TotalSupply++ },
		"UTxO population":        func(g *IOProfileGenesis) { g.UTxO++ },
		"delegator population":   func(g *IOProfileGenesis) { g.StakeDelegators++ },
		"DRep population":        func(g *IOProfileGenesis) { g.DReps++ },
		"future-start allowance": func(g *IOProfileGenesis) { g.FutureOffsetNS++ },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			candidate := profile
			change(&candidate.Genesis)
			require.ErrorContains(t, candidate.Validate(
				candidate.MeasurementNS,
				[]string{"node-0"},
				declared,
			), "genesis geometry differs")
		})
	}
}

func TestIOProfileResolutionRejectsMalformedResolvedProfile(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(map[string]any){
		"name mismatch": func(profile map[string]any) {
			profile["name"] = "ci-test"
		},
		"fractional epoch": func(profile map[string]any) {
			profile["genesis"].(map[string]any)["epoch_length"] = 1.5
		},
		"UTxO disagreement": func(profile map[string]any) {
			profile["derived"].(map[string]any)["utxo_stuffed"] = 3_999_999
		},
		"fractional delegated supply": func(profile map[string]any) {
			profile["derived"].(map[string]any)["supply_delegated"] = 1.5
		},
		"delegated supply disagreement": func(profile map[string]any) {
			profile["derived"].(map[string]any)["supply_delegated"] = 2
		},
		"total supply disagreement": func(profile map[string]any) {
			profile["derived"].(map[string]any)["supply_total"] = 2
		},
		"pool coin disagreement": func(profile map[string]any) {
			profile["genesis"].(map[string]any)["pool_coin"] = 2
		},
		"missing funds balance": func(profile map[string]any) {
			delete(profile["genesis"].(map[string]any), "funds_balance")
		},
		"delegated supply overflow": func(profile map[string]any) {
			profile["composition"].(map[string]any)["n_pools"] = 2
			profile["genesis"].(map[string]any)["per_pool_balance"] = uint64(math.MaxUint64)
			profile["genesis"].(map[string]any)["pool_coin"] = uint64(math.MaxUint64)
		},
		"inexact nanoseconds": func(profile map[string]any) {
			profile["genesis"].(map[string]any)["slot_duration"] = 0.0000000001
		},
		"fractional generator epochs": func(profile map[string]any) {
			profile["generator"].(map[string]any)["epochs"] = 2.5
		},
		"negative cooldown": func(profile map[string]any) {
			profile["generator"].(map[string]any)["init_cooldown"] = -1
		},
		"missing transaction count": func(profile map[string]any) {
			delete(profile["generator"].(map[string]any), "tx_count")
		},
		"zero generator rate": func(profile map[string]any) {
			profile["generator"].(map[string]any)["tps"] = 0
		},
		"zero generator inputs": func(profile map[string]any) {
			profile["generator"].(map[string]any)["inputs_per_tx"] = 0
		},
		"negative generator padding": func(profile map[string]any) {
			profile["generator"].(map[string]any)["add_tx_size"] = -1
		},
		"negative topology hosts": func(profile map[string]any) {
			profile["composition"].(map[string]any)["n_hosts"] = -1
		},
		"inconsistent topology pools": func(profile map[string]any) {
			profile["composition"].(map[string]any)["n_pools"] = 2
		},
		"unknown topology shape": func(profile map[string]any) {
			profile["composition"].(map[string]any)["topology"] = "mesh"
		},
		"empty topology location": func(profile map[string]any) {
			profile["composition"].(map[string]any)["locations"] = []any{""}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile, declared := ioProfileFixture(t)
			path := profile.Inputs["resolved-profile"].Path
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			mutate(document)
			raw, err = json.Marshal(document)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, raw, 0o600))
			digest, err := FileSHA256(path)
			require.NoError(t, err)
			declared[path] = digest
			for key, input := range profile.Inputs {
				if input.Path == path {
					input.SHA256 = digest
					profile.Inputs[key] = input
				}
			}
			require.Error(t, profile.Validate(
				profile.MeasurementNS,
				[]string{"node-0"},
				declared,
			))
		})
	}
}
