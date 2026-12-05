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

package benchci

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestWriteResourceRecordingPersistsIOFilteredDistributions(t *testing.T) {
	selected := selectedChainFixture(t)
	var target struct {
		Header experiment.RecordedBodyHeader `json:"header"`
	}
	require.NoError(t, json.Unmarshal(selected[4].Data, &target))
	hash := hex.EncodeToString(target.Header.Hash)
	parent := hex.EncodeToString(target.Header.Parent)

	forger := referenceForgeRows(t, "AdoptedBlock")
	for i := range forger {
		forger[i].Source = "node"
		forger[i].UTC = time.Date(2026, 1, 1, 0, 0, 1, i*100, time.UTC)
		if _, ok := forger[i].Fields["slot"]; ok {
			forger[i].Fields["slot"] = json.RawMessage(`20`)
		}
		switch forger[i].Namespace {
		case "Forge.Loop.BlockContext":
			forger[i].Fields["current slot"] = json.RawMessage(`20`)
			forger[i].Fields["tipBlockNo"] = json.RawMessage(`2`)
			forger[i].Fields["tip"] = json.RawMessage(`"` + parent + `@10"`)
		case "Forge.Loop.ForgeTickedLedgerState", "Forge.Loop.ForgingMempoolSnapshot":
			forger[i].Fields["prev"] = json.RawMessage(`"` + parent + `@10"`)
		case "Forge.Loop.ForgedBlock":
			forger[i].Fields["block"] = json.RawMessage(`"` + hash + `"`)
			forger[i].Fields["blockNo"] = json.RawMessage(`2`)
			forger[i].Fields["blockPrev"] = json.RawMessage(`"` + parent + `"`)
		case "Forge.Loop.AdoptedBlock":
			forger[i].Fields["blockHash"] = json.RawMessage(`"` + hash + `"`)
			forger[i].Fields["blockSize"] = json.RawMessage(`1234`)
		}
	}
	publication := map[string]any{
		"newtip": hash + "@20",
		"headers": []map[string]string{{
			"hash": hash, "slotNo": "20", "blockNo": "2", "kind": target.Header.Era,
		}},
		"chainLengthDelta": 1,
	}
	forgerRaw := encodeReferenceRows(t, forger)
	forgerRaw = append(forgerRaw, encodeReferenceLine(
		t,
		time.Date(2026, 1, 1, 0, 0, 1, 900, time.UTC),
		"ChainDB.AddBlockEvent.AddedToCurrentChain",
		publication,
	)...)

	peer := map[string]any{
		"connectionId": "127.0.0.1:3001 127.0.0.1:3002",
	}
	observerRaw := []byte{}
	for i, event := range []struct {
		namespace string
		fields    map[string]any
	}{
		{
			"ChainSync.Client.DownloadedHeader",
			map[string]any{"slot": 20, "block": hash, "blockNo": 2, "peer": peer},
		},
		{
			"BlockFetch.Client.SendFetchRequest",
			map[string]any{"head": hash, "length": 1, "peer": peer},
		},
		{
			"BlockFetch.Client.CompletedBlockFetch",
			map[string]any{"block": hash, "delay": 0.001, "size": target.Header.BodySize, "peer": peer},
		},
		{"ChainDB.AddBlockEvent.AddedToCurrentChain", publication},
	} {
		observerRaw = append(observerRaw, encodeReferenceLine(
			t,
			time.Date(2026, 1, 1, 0, 0, 2, i*100, time.UTC),
			event.namespace,
			event.fields,
		)...)
	}

	directory := resourceRecordingFixture(t, false, nil, forgerRaw)
	rows := resourceFixtureRows(t, directory)
	profile, inputs := ioRecordingProfile(t, directory)
	rows = extendIORecordingRows(
		t,
		rows,
		profile,
		inputs,
		observerRaw,
		selected,
		directory,
	)
	writeResourceFixtureRows(t, directory, rows)

	require.NoError(t, WriteResourceRecording(directory))
	raw, err := os.ReadFile(filepath.Join(directory, "resources.json"))
	require.NoError(t, err)
	var recording ResourceRecording
	require.NoError(t, json.Unmarshal(raw, &recording))
	require.NotNil(t, recording.IOChainFilters)
	require.NotEmpty(
		t,
		recording.IOChainFilters.FilteredClusterFirstReceptionDistributions,
	)
	require.NotEmpty(
		t,
		recording.IOChainFilters.FilteredClusterPublicationDistributions,
	)
}

func encodeReferenceRows(t *testing.T, rows []ReferenceObservation) []byte {
	t.Helper()
	var raw []byte
	for _, row := range rows {
		raw = append(raw, encodeReferenceLine(t, row.UTC, row.Namespace, row.Fields)...)
	}
	return raw
}

func encodeReferenceLine(
	t *testing.T,
	at time.Time,
	namespace string,
	fields any,
) []byte {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"at": at, "ns": namespace, "thread": "17", "data": fields,
	})
	require.NoError(t, err)
	return append(raw, '\n')
}

func resourceFixtureRows(t *testing.T, directory string) []experiment.Record {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(directory, "execution.jsonl"))
	require.NoError(t, err)
	var rows []experiment.Record
	for line := range bytes.SplitSeq(bytes.TrimSpace(raw), []byte{'\n'}) {
		var row experiment.Record
		require.NoError(t, json.Unmarshal(line, &row))
		if row.Kind != "journal.final" {
			rows = append(rows, row)
		}
	}
	return rows
}

func ioRecordingProfile(
	t *testing.T,
	directory string,
) (experiment.IOProfileResolution, map[string]string) {
	t.Helper()
	entry := experiment.IOProfileCatalog()[0]
	write := func(name string, value []byte) experiment.IOProfileInput {
		path := filepath.Join(directory, name)
		require.NoError(t, os.WriteFile(path, value, 0o600))
		digest, err := experiment.FileSHA256(path)
		require.NoError(t, err)
		return experiment.IOProfileInput{
			Disposition: "artifact", Path: path, SHA256: digest,
		}
	}
	resolved, err := json.Marshal(map[string]any{
		"name": entry.Name, "scenario": "fixed-loaded",
		"cluster": nil,
		"composition": map[string]any{
			"locations": []string{"loopback"}, "n_bft_hosts": 0,
			"n_singular_hosts": 2, "n_dense_hosts": 0,
			"dense_pool_density": 1, "with_proxy": false,
			"with_explorer": false, "topology": "uni-circle",
			"n_hosts": 2, "n_pools": 2, "n_singular_pools": 2,
			"n_dense_pools": 0, "n_pool_hosts": 2,
		},
		"genesis": map[string]any{
			"slot_duration": 20, "epoch_length": 21600,
			"active_slots_coeff": 0.025, "parameter_k": 3,
			"utxo_keys":        1,
			"per_pool_balance": int64(1_000_000_000_000_000),
			"pool_coin":        int64(1_000_000_000_000_000),
			"funds_balance":    int64(10_000_000_000_000),
			"utxo":             0, "dreps": 0,
		},
		"generator": map[string]any{
			"epochs": 1, "init_cooldown": 0, "tps": 15,
			"tx_count": 45, "inputs_per_tx": 2, "outputs_per_tx": 2,
			"tx_fee": 1_000_000, "add_tx_size": 100,
		},
		"tracer": map[string]any{
			"ekg": false, "withresources": false, "timeseries": false,
		},
		"workloads": []any{},
		"node": map[string]any{
			"shutdown_on_slot_synced": nil, "shutdown_on_block_synced": nil,
			"snapshot_interval_override": 0,
			"verbatim":                   map[string]any{"EnableP2P": true},
			"utxo_lsmt":                  false, "ssd_directory": nil,
			"tracer": false, "tracing_backend": "trace-dispatcher",
			"rts_flags_override": []string{}, "heap_limit": nil,
		},
		"derived": map[string]any{
			"delegators_effective": 1, "utxo_stuffed": 0,
			"supply_delegated":      int64(2_000_000_000_000_000),
			"supply_total":          int64(2_010_000_000_000_000),
			"genesis_future_offset": 0, "generator_duration": 3,
			"shutdown_time": nil,
		},
	})
	require.NoError(t, err)
	resolvedInput := write("resolved-profile.json", resolved)
	genesisInput := write("genesis.json", []byte(`{
  "epochLength":21600,
  "securityParam":3,
  "activeSlotsCoeff":0.025,
  "protocolParams":{"maxBlockBodySize":65536}
}`))
	filterInput := write("filters.json", []byte(`[]`))
	generatorInput := write("generator.json", []byte(`{"workload":"fixed-loaded"}`))
	inputs := map[string]experiment.IOProfileInput{}
	for _, name := range []string{
		"resolved-profile", "genesis", "protocol-parameters", "topology",
		"dataset", "generator", "filters", "snapshot-policy", "node-configuration",
	} {
		inputs[name] = experiment.IOProfileInput{
			Disposition: "not-applicable", Reason: "fixture has no " + name + " input",
		}
	}
	inputs["resolved-profile"] = resolvedInput
	inputs["genesis"] = genesisInput
	inputs["protocol-parameters"] = genesisInput
	inputs["filters"] = filterInput
	inputs["generator"] = generatorInput
	topology := experiment.IOProfileTopology{
		Locations: []string{"loopback"}, Kind: "uni-circle",
		Hosts: 2, PoolHosts: 2, SingularHosts: 2,
		DensePoolDensity: 1, Pools: 2, SingularPools: 2,
	}
	inputs["topology"] = writeIOProfileTopologyFixture(
		t,
		directory,
		topology,
	)
	startup := int64(0)
	settings := experiment.IOProfileNodeSettings{
		TransactionSubmissionStartupNS: &startup,
		StorageBackend:                 "fixture",
		RuntimeOptions:                 []string{},
		TracingMode:                    "fixture",
		SnapshotPolicy:                 experiment.IOProfileSnapshotsDisabled,
	}
	profile := experiment.IOProfileResolution{
		SourceRevision: experiment.IOProfileSourceRevision,
		Name:           entry.Name, Family: entry.Family, Scenario: "fixed-loaded",
		EnableP2P: true, PopulationIdentity: entry.PopulationIdentity,
		MeasurementNS: 3_000_000_000,
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: 20_000_000_000, EpochLength: 21600,
			ActiveSlotsCoefficient: "1/40", SecurityParameter: 3,
			UTxOKeys: 1, PerPoolBalance: 1_000_000_000_000_000,
			DelegatedSupply: 2_000_000_000_000_000,
			FundsBalance:    10_000_000_000_000,
			TotalSupply:     2_010_000_000_000_000,
			StakeDelegators: 1,
		},
		Topology: topology,
		Lifecycle: experiment.IOProfileLifecycle{
			GeneratorEpochs: 1, GeneratorDurationNS: 3_000_000_000,
		},
		Generator: experiment.IOProfileGenerator{
			TransactionsPerSecond: "15", TransactionCount: 45,
			InputsPerTx: 2, OutputsPerTx: 2, FeeLovelace: 1_000_000,
			MinimumUTxOLovelace: 10_000_000, AddTxSize: 100, TTL: 1_000_000,
		},
		Tracer:    &experiment.IOProfileTracer{},
		Workloads: []experiment.IOProfileWorkload{},
		ReferenceNode: experiment.IOProfileReferenceNode{
			TracingBackend: "trace-dispatcher", RTSFlagsOverride: []string{},
		},
		Inputs: inputs, ArtifactRevisions: map[string]string{"registry": "fixture"},
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"node": settings, "observer": settings,
		},
	}
	declared := map[string]string{}
	for _, input := range inputs {
		if input.Disposition == "artifact" {
			declared[input.Path] = input.SHA256
		}
	}
	return profile, declared
}

func extendIORecordingRows(
	t *testing.T,
	rows []experiment.Record,
	profile experiment.IOProfileResolution,
	inputs map[string]string,
	observerRaw []byte,
	selected []experiment.Record,
	directory string,
) []experiment.Record {
	t.Helper()
	configPath := filepath.Join(directory, "reference-config.json")
	configRaw := []byte(`{"TxSubmissionInitDelay":0,"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":true,"TraceOptions":{"":{"detail":"DDetailed","severity":"Info","backends":["Stdout MachineFormat"]},"TxSubmission.TxInbound":{"severity":"Debug"}}}`)
	require.NoError(t, os.WriteFile(configPath, configRaw, 0o600))
	configDigest, err := experiment.FileSHA256(configPath)
	require.NoError(t, err)
	inputs[configPath] = configDigest
	referenceConfig := &experiment.ReferenceTxConfiguration{
		Path: configPath,
		JSON: configRaw,
	}
	configArguments := []string{"run", "--config", configPath}
	var observerRows []experiment.Record
	for i := range rows {
		row := rows[i]
		switch row.Kind {
		case "trial.preparation":
			var plan resourcePlan
			require.NoError(t, json.Unmarshal(row.Data, &plan))
			plan.IOProfile = &profile
			plan.Generator = &experiment.GeneratorPlan{
				Process: experiment.ProcessSpec{
					Name: "generator", Generation: 1,
					Executable: "/fixture/generator", Directory: directory,
					StateDirectory: filepath.Join(directory, "generator-state"),
					SHA256:         strings.Repeat("d", 64), InputFiles: inputs,
				},
				DeclaredOffers: profile.Generator.TransactionCount,
			}
			plan.Nodes[0].Process.Arguments = configArguments
			plan.Nodes[0].Process.InputFiles = inputs
			plan.Nodes[0].ReferenceTxConfiguration = referenceConfig
			observer := plan.Nodes[0]
			observer.Process.Name = "observer"
			observer.Process.Executable = "/fixture/observer"
			observer.Process.StateDirectory = "/fixture/observer-state"
			observer.Process.SHA256 = strings.Repeat("c", 64)
			observer.Process.InputFiles = inputs
			plan.Nodes = append(plan.Nodes, observer)
			row.Data, _ = json.Marshal(plan)
			rows[0] = row
		case "process.start", "resource.sampler.start", "resource.sample", "resource.sampler.final":
			if row.Source != "node" {
				continue
			}
			copy := row
			copy.Source = "observer"
			switch row.Kind {
			case "process.start":
				var started struct {
					Identity experiment.ProcessIdentity `json:"identity"`
					Spec     experiment.ProcessSpec     `json:"spec"`
				}
				require.NoError(t, json.Unmarshal(row.Data, &started))
				started.Spec.Arguments = configArguments
				started.Spec.InputFiles = inputs
				started.Identity.Arguments = append(
					[]string{started.Spec.Executable},
					started.Spec.Arguments...,
				)
				row.Data, _ = json.Marshal(started)
				rows[i] = row
				started.Spec.Name = "observer"
				started.Spec.Executable = "/fixture/observer"
				started.Spec.StateDirectory = "/fixture/observer-state"
				started.Spec.SHA256 = strings.Repeat("c", 64)
				started.Identity.PID = 11
				started.Identity.StartTicks = 21
				started.Identity.SHA256 = started.Spec.SHA256
				started.Identity.Arguments = append(
					[]string{started.Spec.Executable},
					started.Spec.Arguments...,
				)
				copy.Data, _ = json.Marshal(started)
			case "resource.sample":
				var sample experiment.ResourceSample
				require.NoError(t, json.Unmarshal(row.Data, &sample))
				sample.Identity.Arguments = append(
					[]string{sample.Identity.Arguments[0]},
					configArguments...,
				)
				row.Data, _ = json.Marshal(sample)
				rows[i] = row
				sample.Identity.PID = 11
				sample.Identity.StartTicks = 21
				sample.Identity.SHA256 = strings.Repeat("c", 64)
				sample.Identity.Arguments = append(
					[]string{"/fixture/observer"},
					configArguments...,
				)
				copy.Data, _ = json.Marshal(sample)
			}
			observerRows = append(observerRows, copy)
		}
	}
	rows = append(rows, observerRows...)
	baseline := withRecordedSlotClock(t, []experiment.Record{{}, {}}, nil)[2]
	rows = append(rows, baseline)
	baseline.Source = "observer"
	rows = append(rows, baseline)
	roleData, err := json.Marshal(map[string]any{
		"kind": "selected-chain-node-to-client", "eligible_nodes": false,
		"endpoints": []map[string]any{
			{"Name": "node", "Address": "", "IsReference": true},
			{"Name": "observer", "Address": "", "IsReference": true},
		},
	})
	require.NoError(t, err)
	role := experiment.Record{
		Source: "selected-chain-collector", Kind: "collector.roles", Data: roleData,
	}
	var observerStart experiment.Record
	for _, row := range observerRows {
		if row.Kind == "process.start" {
			observerStart = row
			break
		}
	}
	var ordered []experiment.Record
	for _, row := range rows {
		if row.Source == "observer" && row.Kind == "process.start" {
			continue
		}
		if row.Kind == "trial.measurement.start" {
			ordered = append(ordered, observerStart, role)
			for _, name := range []string{"node", "observer"} {
				for _, chainRow := range selected {
					chainRow.Source = name + ".selected_chain"
					ordered = append(ordered, chainRow)
				}
			}
		}
		ordered = append(ordered, row)
	}
	rows = ordered
	rows = append(rows, captureResourceFixtureStream(
		t, directory, "observer.stdout", observerRaw,
	)...)
	rows = append(rows, captureResourceFixtureStream(
		t, directory, "observer.stderr", nil,
	)...)
	return rows
}

func captureResourceFixtureStream(
	t *testing.T,
	directory string,
	source string,
	raw []byte,
) []experiment.Record {
	t.Helper()
	var index, stored bytes.Buffer
	j := experiment.NewJournal(&index)
	require.NoError(t, experiment.CaptureStream(
		bytes.NewReader(raw), io.Discard, j, source, 1, nil,
	))
	require.NoError(t, j.Finish(nil))
	var rows []experiment.Record
	require.NoError(t, experiment.ReadJournal(
		&index,
		func(row experiment.Record) error { rows = append(rows, row); return nil },
	))
	z := gzip.NewWriter(&stored)
	_, err := z.Write(raw)
	require.NoError(t, err)
	require.NoError(t, z.Close())
	stream, suffix, found := strings.Cut(source, ".")
	require.True(t, found)
	name := stream + ".1." + suffix + ".raw.gz"
	require.NoError(t, os.WriteFile(filepath.Join(directory, name), stored.Bytes(), 0o600))
	data, err := json.Marshal(experiment.RawArtifact{
		Artifact: name, Bytes: int64(len(raw)), SHA256: resourceFixtureHash(raw),
		Complete: true, Compression: "gzip", StoredBytes: int64(stored.Len()),
		StoredSHA256: resourceFixtureHash(stored.Bytes()),
	})
	require.NoError(t, err)
	rows = append(rows, experiment.Record{
		Source: source, Session: 1, Kind: "stream.final", Data: data,
	})
	return rows
}

func writeResourceFixtureRows(
	t *testing.T,
	directory string,
	rows []experiment.Record,
) {
	t.Helper()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var journal bytes.Buffer
	sequence := make(map[string]uint64)
	for i, row := range rows {
		row.Version = 1
		row.Sequence = uint64(i + 1)
		row.ElapsedNS = 10_000_000_000 + int64(i)
		row.At = base.Add(time.Duration(row.ElapsedNS))
		key := row.Source + "/" + string(rune(row.Session))
		sequence[key]++
		row.SourceSequence = sequence[key]
		raw, err := json.Marshal(row)
		require.NoError(t, err)
		journal.Write(raw)
		journal.WriteByte('\n')
	}
	footer, err := json.Marshal(struct {
		Records  uint64 `json:"records"`
		SHA256   string `json:"sha256"`
		Complete bool   `json:"complete"`
	}{uint64(len(rows)), resourceFixtureHash(journal.Bytes()), true})
	require.NoError(t, err)
	last, err := json.Marshal(experiment.Record{
		Version: 1, Sequence: uint64(len(rows) + 1), Source: "collector",
		Kind: "journal.final", At: base.Add(11 * time.Second),
		ElapsedNS: 11_000_000_000, Data: footer,
	})
	require.NoError(t, err)
	journal.Write(last)
	journal.WriteByte('\n')
	require.NoError(t, os.WriteFile(
		filepath.Join(directory, "execution.jsonl"), journal.Bytes(), 0o600,
	))
	receipt, err := json.Marshal(struct {
		Version int    `json:"version"`
		SHA256  string `json:"journal_sha256"`
	}{1, resourceFixtureHash(journal.Bytes())})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(
		filepath.Join(directory, "execution.complete.json"), append(receipt, '\n'), 0o600,
	))
}
