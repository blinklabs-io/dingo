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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	dblifecycle "github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/dingo/internal/tracing"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func resourceNativeStream(t *testing.T, extra ...func(trace.Tracer)) []byte {
	return resourceNativeStreamFixture(t, true, extra...)
}

func resourceNativeStreamFixture(
	t *testing.T,
	includeSnapshot bool,
	extra ...func(trace.Tracer),
) []byte {
	t.Helper()
	var raw bytes.Buffer
	exporter, err := stdouttrace.New(
		stdouttrace.WithWriter(&raw),
		stdouttrace.WithPrettyPrint(),
	)
	require.NoError(t, err)
	completion := tracing.NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(completion),
	)
	for _, name := range []string{"blockfetch.transport.finalize", "blockfetch.receive.finalize"} {
		_, span := provider.Tracer(tracing.Name).
			Start(t.Context(), name, trace.WithAttributes(
				attribute.Bool(
					"observation.complete",
					true,
				),
				attribute.Int("transport.records", 0),
				attribute.Int("receive.records", 0),
			))
		span.End()
	}
	if includeSnapshot {
		start := time.Now()
		_, snapshot := provider.Tracer(tracing.Name).
			Start(t.Context(), "snapshot.local", trace.WithTimestamp(start), trace.WithAttributes(
				attribute.String("snapshot.trigger", "manual"),
				attribute.String("snapshot.outcome", "completed"),
				attribute.Bool("snapshot.finalized", true),
				attribute.Bool("snapshot.tip_known", true),
				attribute.Int64("snapshot.duration_ns", 5_000_000),
				attribute.String("snapshot.tip_slot", "42"),
				attribute.String("snapshot.tip_block_number", "7"),
				attribute.String("snapshot.tip_hash", strings.Repeat("b", 64)),
			),
			)
		snapshot.End(trace.WithTimestamp(start.Add(5 * time.Millisecond)))
	}
	for _, observe := range extra {
		observe(provider.Tracer(tracing.Name))
	}
	require.NoError(t, completion.Finalize(t.Context(), provider))
	return raw.Bytes()
}

func TestValidateResourceTerminationBindsObservedSelectedChains(t *testing.T) {
	t.Parallel()
	target := uint64(8)
	plan := resourcePlan{
		MeasurementNS: int64(time.Minute),
		IOProfile:     &experiment.IOProfileResolution{},
		Termination: &experiment.ChainTermination{
			BlockSynced: &target,
		},
		Nodes: []resourceNodePlan{
			{Process: experiment.ProcessSpec{Name: "dingo"}, Eligible: true},
			{
				Process:  experiment.ProcessSpec{Name: "reference"},
				Eligible: true,
			},
		},
	}
	observed := &resourceTermination{
		Target: *plan.Termination,
		Snapshots: []struct {
			Node      string `json:"node"`
			Connected bool   `json:"connected"`
			Tip       struct {
				Slot  uint64 `json:"slot"`
				Block uint64 `json:"block"`
			} `json:"tip"`
		}{
			{Node: "dingo", Connected: true},
			{Node: "reference", Connected: true},
		},
	}
	for index := range observed.Snapshots {
		observed.Snapshots[index].Tip.Block = target
	}
	require.NoError(
		t,
		validateResourceTermination(plan, observed, int64(30*time.Second)),
	)

	require.ErrorContains(
		t,
		validateResourceTermination(plan, nil, int64(30*time.Second)),
		"lacks a bounded compatible measurement window",
	)
	observed.Snapshots[1].Tip.Block--
	require.ErrorContains(
		t,
		validateResourceTermination(plan, observed, int64(30*time.Second)),
		"target was not reached",
	)
	plan.Termination = nil
	require.NoError(
		t,
		validateResourceTermination(plan, nil, plan.MeasurementNS),
	)
	require.ErrorContains(
		t,
		validateResourceTermination(plan, nil, int64(30*time.Second)),
		"fixed resource trial",
	)
}

func TestValidatePreparedChainSyncMeasurementBindsExactPointAndWindow(
	t *testing.T,
) {
	t.Parallel()
	const slot = uint64(42)
	window := int64(2 * time.Second)
	newPlan := func() resourcePlan {
		server := resourceNodePlan{
			Process: experiment.ProcessSpec{Name: "server"},
			Mode:    "managed",
		}
		server.Endpoint.IsDingo = true
		explorer := resourceNodePlan{
			Process: experiment.ProcessSpec{
				Name: "explorer", StartGate: true,
			},
			Mode: "managed", Eligible: true,
		}
		explorer.Endpoint.IsDingo = true
		plan := resourcePlan{
			MeasurementNS: int64(3 * time.Second),
			IOProfile: &experiment.IOProfileResolution{
				ChainSync: &experiment.IOProfileChainSyncReference{
					ShutdownOnSlotSynced: slot,
					ChainDBServer: experiment.IOProfileChainSyncRole{
						CertifiedPrefix: mithrilidentity.Prefix{
							Tip: mithrilidentity.Point{
								Slot: slot,
								Hash: strings.Repeat("a", 64),
							},
						},
					},
				},
			},
			Nodes: []resourceNodePlan{server, explorer},
		}
		plan.ChainSyncPrepared = &resourceChainSyncPreparedPlan{
			ChainDBServer: "server", Explorer: "explorer",
		}
		return plan
	}
	newObserved := func(plan resourcePlan) *preparedChainSyncMeasurement {
		point := plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Tip
		return &preparedChainSyncMeasurement{
			Target: point, NtNObserved: point, NtCObserved: point,
			DurationNS: window,
		}
	}
	require.NoError(
		t,
		validatePreparedChainSyncMeasurement(
			newPlan(),
			newObserved(newPlan()),
			window,
		),
	)
	require.Error(
		t,
		validatePreparedChainSyncMeasurement(newPlan(), nil, window),
	)

	tests := []struct {
		name   string
		mutate func(*resourcePlan, *preparedChainSyncMeasurement, *int64)
	}{
		{
			name: "missing evidence",
			mutate: func(_ *resourcePlan, observed *preparedChainSyncMeasurement, _ *int64) {
				*observed = preparedChainSyncMeasurement{}
			},
		},
		{
			name: "observed hash",
			mutate: func(_ *resourcePlan, observed *preparedChainSyncMeasurement, _ *int64) {
				observed.NtCObserved.Hash = strings.Repeat("b", 64)
			},
		},
		{
			name: "target slot",
			mutate: func(_ *resourcePlan, observed *preparedChainSyncMeasurement, _ *int64) {
				observed.Target.Slot--
			},
		},
		{
			name: "uppercase profile hash",
			mutate: func(plan *resourcePlan, _ *preparedChainSyncMeasurement, _ *int64) {
				plan.IOProfile.ChainSync.ChainDBServer.CertifiedPrefix.Tip.Hash =
					strings.Repeat(
						"A",
						64,
					)
			},
		},
		{
			name: "profile shutdown slot",
			mutate: func(plan *resourcePlan, _ *preparedChainSyncMeasurement, _ *int64) {
				plan.IOProfile.ChainSync.ShutdownOnSlotSynced++
			},
		},
		{
			name: "duration differs from boundary",
			mutate: func(_ *resourcePlan, observed *preparedChainSyncMeasurement, _ *int64) {
				observed.DurationNS--
			},
		},
		{
			name: "zero duration",
			mutate: func(_ *resourcePlan, observed *preparedChainSyncMeasurement, value *int64) {
				observed.DurationNS = 0
				*value = 0
			},
		},
		{
			name: "watchdog exceeded",
			mutate: func(plan *resourcePlan, observed *preparedChainSyncMeasurement, value *int64) {
				*value = plan.MeasurementNS + 1
				observed.DurationNS = *value
			},
		},
		{
			name: "role binding",
			mutate: func(plan *resourcePlan, _ *preparedChainSyncMeasurement, _ *int64) {
				plan.Nodes[1].Endpoint.IsReference = true
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			plan := newPlan()
			observed := newObserved(plan)
			gotWindow := window
			test.mutate(&plan, observed, &gotWindow)
			require.Error(
				t,
				validatePreparedChainSyncMeasurement(
					plan,
					observed,
					gotWindow,
				),
			)
		})
	}
}

func TestResourceGeneratorPrelaunchRetainsGenesisBaseline(t *testing.T) {
	t.Parallel()
	path := "/inputs/shelley-genesis.json"
	digest := strings.Repeat("a", 64)
	plan := resourcePlan{
		Generator: &experiment.GeneratorPlan{},
		GeneratorPrelaunch: &resourceGeneratorPrelaunchPlan{
			SystemStart: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		GeneratedGenesisBaseline: &resourceGeneratedGenesisBaselinePlan{
			Path: path, SHA256: digest, UTxOEntries: 10,
		},
		MinimumInitialUTxOEntries: 10,
		Nodes: []resourceNodePlan{{
			Mode: "managed",
			Process: experiment.ProcessSpec{
				InputFiles: map[string]string{path: digest},
			},
		}},
	}
	require.NoError(t, validateResourceGeneratorPrelaunchPlan(plan))

	withoutBaseline := plan
	withoutBaseline.GeneratedGenesisBaseline = nil
	require.Error(t, validateResourceGeneratorPrelaunchPlan(withoutBaseline))

	unbound := plan
	unbound.Nodes = slices.Clone(plan.Nodes)
	unbound.Nodes[0].Process.InputFiles = map[string]string{}
	require.Error(t, validateResourceGeneratorPrelaunchPlan(unbound))
}

func resourceRecordingFixture(
	t *testing.T,
	native bool,
	edit func([]experiment.Record) []experiment.Record,
	streamOverride ...[]byte,
) string {
	t.Helper()
	return resourceRecordingFixtureAt(
		t,
		t.TempDir(),
		native,
		edit,
		streamOverride...,
	)
}

func resourceRecordingFixtureAt(
	t *testing.T,
	directory string,
	native bool,
	edit func([]experiment.Record) []experiment.Record,
	streamOverride ...[]byte,
) string {
	t.Helper()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	spec := experiment.ProcessSpec{
		Name: "node", Generation: 1, Executable: "/fixture/node",
		Directory: "/fixture", StateDirectory: "/fixture/state", SHA256: strings.Repeat("a", 64),
	}
	id := experiment.ProcessIdentity{
		PID: 10, BootID: "boot", StartTicks: 20,
		Attestation: "running-image", SHA256: spec.SHA256, WorkingDirectory: spec.Directory,
		NetworkNamespace: "namespace", Arguments: []string{spec.Executable},
	}
	var rows []experiment.Record
	add := func(source, kind string, session uint64, occurrence time.Time, data any) {
		raw, err := json.Marshal(data)
		require.NoError(t, err)
		rows = append(
			rows,
			experiment.Record{
				Source:     source,
				Session:    session,
				Kind:       kind,
				Occurrence: occurrence,
				Data:       raw,
			},
		)
	}
	node := resourceNodePlan{
		Process:       spec,
		Mode:          "managed",
		Eligible:      true,
		RequireNative: native,
	}
	node.Endpoint.IsDingo, node.Endpoint.IsReference = native, !native
	node.Endpoint.Role = "producer"
	add(
		"controller",
		"trial.preparation",
		0,
		base,
		resourcePlan{
			Version:       1,
			ID:            "resource-fixture",
			MeasurementNS: 3_000_000_000,
			Nodes:         []resourceNodePlan{node},
		},
	)
	add(
		"node",
		"process.start",
		1,
		base,
		map[string]any{"identity": id, "spec": spec},
	)
	add(
		"node",
		"resource.sampler.start",
		1,
		base.Add(100*time.Millisecond),
		resourceAnchor{
			ControllerNS: 100_000_000, PeriodNS: int64(time.Second), ToleranceNS: int64(100 * time.Millisecond),
		},
	)
	add(
		"controller",
		"trial.ready",
		0,
		base.Add(125*time.Millisecond),
		[]map[string]any{{"node": "node"}},
	)
	add(
		"controller",
		"trial.measurement.start",
		0,
		base.Add(150*time.Millisecond),
		experiment.MeasurementBoundary{
			Scheduled: base.Add(
				150 * time.Millisecond,
			), ScheduledNS: 150_000_000,
			OccurredNS: 150_000_001, DurationNS: 3_000_000_000, WakeLatenessNS: 1,
		},
	)
	for i := range int64(5) {
		at := i * int64(time.Second)
		sample := experiment.ResourceSample{
			Identity: id, Scheduled: base.Add(time.Duration(100_000_000 + at)), At: base.Add(time.Duration(110_000_000 + at)),
			ElapsedNS: at + 10_000_000, CounterStartNS: at, CounterEndNS: at + 10_000_000,
			ReadNS: 10_000_000, CPUSeconds: 10 + float64(i)*0.5, RSSBytes: 1000 + uint64(i), OSThreads: 2,
			ReadBytes: 100 + 1000*uint64(
				i,
			), WriteBytes: 200 + 2000*uint64(i), ReadChars: 300 + 3000*uint64(i), WriteChars: 400 + 4000*uint64(i),
			Clock: experiment.ClockQuality{
				At:           base.Add(time.Duration(100_000_000 + at)),
				Synchronized: false,
			},
		}
		if i > 0 {
			sample.IntervalNS = int64(time.Second)
		}
		add("node", "resource.sample", 1, time.Time{}, sample)
	}
	add(
		"node",
		"resource.sampler.final",
		1,
		base.Add(4200*time.Millisecond),
		map[string]any{
			"samples":               5,
			"controller_elapsed_ns": int64(4_200_000_000),
			"complete":              true,
		},
	)
	add(
		"controller",
		"trial.measurement.end",
		0,
		base.Add(3150*time.Millisecond),
		experiment.MeasurementBoundary{
			Scheduled: base.Add(
				3150 * time.Millisecond,
			), ScheduledNS: 3_150_000_000,
			OccurredNS: 3_150_000_001, DurationNS: 3_000_000_000, WakeLatenessNS: 1,
		},
	)
	for _, suffix := range []string{"stdout", "stderr"} {
		var raw []byte
		if suffix == "stdout" {
			if len(streamOverride) > 0 {
				raw = streamOverride[0]
			} else if native {
				raw = resourceNativeStream(t)
			}
		}
		var index, stored bytes.Buffer
		j := experiment.NewJournal(&index)
		require.NoError(
			t,
			experiment.CaptureStream(
				bytes.NewReader(raw),
				io.Discard,
				j,
				"node."+suffix,
				1,
				nil,
			),
		)
		require.NoError(t, j.Finish(nil))
		require.NoError(
			t,
			experiment.ReadJournal(
				&index,
				func(row experiment.Record) error { rows = append(rows, row); return nil },
			),
		)
		z := gzip.NewWriter(&stored)
		_, err := z.Write(raw)
		require.NoError(t, err)
		require.NoError(t, z.Close())
		name := "node.1." + suffix + ".raw.gz"
		require.NoError(
			t,
			os.WriteFile(filepath.Join(directory, name), stored.Bytes(), 0o600),
		)
		add(
			"node."+suffix,
			"stream.final",
			1,
			base,
			experiment.RawArtifact{
				Artifact:     name,
				Bytes:        int64(len(raw)),
				SHA256:       resourceFixtureHash(raw),
				Complete:     true,
				Compression:  "gzip",
				StoredBytes:  int64(stored.Len()),
				StoredSHA256: resourceFixtureHash(stored.Bytes()),
			},
		)
	}
	if edit != nil {
		rows = edit(rows)
	}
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
	last, err := json.Marshal(
		experiment.Record{
			Version:   1,
			Sequence:  uint64(len(rows) + 1),
			Source:    "collector",
			Kind:      "journal.final",
			At:        base.Add(11 * time.Second),
			ElapsedNS: 11_000_000_000,
			Data:      footer,
		},
	)
	require.NoError(t, err)
	journal.Write(last)
	journal.WriteByte('\n')
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(directory, "execution.jsonl"),
			journal.Bytes(),
			0o600,
		),
	)
	receipt, err := json.Marshal(struct {
		Version int    `json:"version"`
		SHA256  string `json:"journal_sha256"`
	}{1, resourceFixtureHash(journal.Bytes())})
	require.NoError(t, err)
	require.NoError(
		t,
		os.WriteFile(
			filepath.Join(directory, "execution.complete.json"),
			append(receipt, '\n'),
			0o600,
		),
	)
	return directory
}

func resourceFixtureHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func preparedChainSyncProfileFixture(
	t *testing.T,
	directory string,
) (experiment.IOProfileResolution, string, string) {
	return chainSyncProfileFixture(
		t,
		directory,
		"chainsync-early-byron-notracer",
	)
}

func chainSyncProfileFixture(
	t *testing.T,
	directory string,
	name string,
) (experiment.IOProfileResolution, string, string) {
	t.Helper()
	var entry experiment.IOProfileCatalogEntry
	for _, candidate := range experiment.IOProfileCatalog() {
		if candidate.Name == name {
			entry = candidate
			break
		}
	}
	require.NotNil(t, entry.ChainSyncReference)
	reference := *entry.ChainSyncReference
	traceForwarding := !strings.HasSuffix(name, "-notracer")
	document := map[string]any{
		"name": name, "scenario": "chainsync", "preset": reference.Preset,
		"cluster": nil,
		"composition": map[string]any{
			"locations": []string{"loopback"}, "n_bft_hosts": 0,
			"n_singular_hosts": 0, "n_dense_hosts": 0,
			"dense_pool_density": 1, "with_proxy": false,
			"with_explorer": true, "with_chaindb_server": true,
			"topology": "uni-circle", "n_hosts": 0, "n_pools": 0,
			"n_singular_pools": 0, "n_dense_pools": 0,
			"n_pool_hosts": 0,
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
	path := filepath.Join(directory, "resolved-chainsync-profile.json")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	digest := resourceFixtureHash(raw)
	shutdown := reference.ShutdownOnSlotSynced
	shutdownNS := int64(shutdown) * int64(time.Second)
	inputs := map[string]experiment.IOProfileInput{}
	for _, inputName := range []string{
		"resolved-profile", "genesis", "protocol-parameters", "topology",
		"dataset", "generator", "filters", "snapshot-policy",
		"node-configuration",
	} {
		inputs[inputName] = experiment.IOProfileInput{
			Disposition: "not-applicable",
			Reason: "the prepared ChainSync lifecycle does not consume this " +
				"standalone input",
		}
	}
	inputs["resolved-profile"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: path, SHA256: digest,
	}
	return experiment.IOProfileResolution{
		SourceRevision:     experiment.IOProfileSourceRevision,
		Name:               name,
		Family:             entry.Family,
		Scenario:           "chainsync",
		EnableP2P:          true,
		PopulationIdentity: entry.PopulationIdentity,
		MeasurementNS:      shutdownNS,
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: int64(time.Second), EpochLength: 432_000,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 2_160,
			UTxOKeys: 1, FundsBalance: 10_000_000_000_000,
			TotalSupply:    10_000_000_000_000,
			FutureOffsetNS: int64(40 * time.Second),
		},
		Topology: experiment.IOProfileTopology{
			Locations: []string{"loopback"}, Kind: "uni-circle",
			DensePoolDensity: 1, WithExplorer: true,
			WithChainDBServer: true,
		},
		ChainSync: &reference,
		Lifecycle: experiment.IOProfileLifecycle{
			ShutdownOnSlotSynced: &shutdown,
			ShutdownTimeNS:       &shutdownNS,
		},
		Inputs: inputs,
		ArtifactRevisions: map[string]string{
			"cardano-node": experiment.IOProfileSourceRevision,
		},
		Tracer:    &experiment.IOProfileTracer{},
		Workloads: []experiment.IOProfileWorkload{},
		ReferenceNode: experiment.IOProfileReferenceNode{
			TraceForwarding: traceForwarding,
			TracingBackend:  "trace-dispatcher", RTSFlagsOverride: []string{},
		},
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"explorer": {
				StorageBackend:        experiment.IOProfileDingoCoreStorage,
				RuntimeOptions:        []string{},
				TracingMode:           experiment.IOProfileDingoTracingDisabled,
				SnapshotPolicy:        experiment.IOProfileSnapshotsScheduled,
				SnapshotIntervalSlots: 4_230,
				SnapshotOffsetSlots:   1_000,
				SnapshotRetention:     2,
			},
		},
	}, path, digest
}

func preparedChainSyncNodeRow(
	t *testing.T,
	directory string,
	row experiment.Record,
	name string,
	spec experiment.ProcessSpec,
	identity experiment.ProcessIdentity,
) experiment.Record {
	t.Helper()
	row.Source = strings.TrimPrefix(row.Source, "node")
	row.Source = name + row.Source
	row.Session = spec.Generation
	switch row.Kind {
	case "process.start":
		row.Data = fixtureJSON(t, map[string]any{
			"identity": identity,
			"spec":     spec,
		})
	case "resource.sample":
		var sample experiment.ResourceSample
		require.NoError(t, json.Unmarshal(row.Data, &sample))
		sample.Identity = identity
		row.Data = fixtureJSON(t, sample)
	case "stream.final":
		var artifact experiment.RawArtifact
		require.NoError(t, json.Unmarshal(row.Data, &artifact))
		oldPath := filepath.Join(directory, artifact.Artifact)
		artifact.Artifact = strings.Replace(
			artifact.Artifact,
			"node.",
			name+".",
			1,
		)
		raw, err := os.ReadFile(oldPath)
		require.NoError(t, err)
		require.NoError(
			t,
			os.WriteFile(
				filepath.Join(directory, artifact.Artifact),
				raw,
				0o600,
			),
		)
		row.Data = fixtureJSON(t, artifact)
	}
	return row
}

func fixtureJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	return raw
}

func fixturePreparedPlanJSON(
	t *testing.T,
	plan resourcePlan,
) json.RawMessage {
	t.Helper()
	return fixtureJSON(t, plan)
}

func preparedChainSyncSnapshotRows(
	t *testing.T,
	profile experiment.IOProfileResolution,
) []experiment.Record {
	t.Helper()
	policy, err := profile.SnapshotPolicy()
	require.NoError(t, err)
	slots, err := preparedSnapshotSlots(
		policy,
		profile.ChainSync.Explorer.CertifiedPrefix.Tip.Slot,
		profile.ChainSync.ChainDBServer.CertifiedPrefix.Tip.Slot,
	)
	require.NoError(t, err)
	ids := make([]string, 0, len(slots))
	rows := make([]experiment.Record, 0, len(slots)*2)
	for index, slot := range slots {
		id := fmt.Sprintf("snapshot-%03d", index)
		label := fmt.Sprintf("chainsync-slot-%d", slot)
		ids = append(ids, id)
		manifest := dblifecycle.Manifest{
			FormatVersion:        dblifecycle.ManifestFormatVersionImmutable,
			ID:                   id,
			CreatedAt:            time.Unix(int64(index+1), 0).UTC(),
			Trigger:              dblifecycle.TriggerManual,
			Name:                 label,
			StorageMode:          "core",
			Network:              "mainnet",
			TipSlot:              slot,
			TipHash:              bytes.Repeat([]byte{byte(index + 1)}, 32),
			TipBlockNumber:       uint64(index + 1),
			BlobPlugin:           "badger",
			MetadataPlugin:       "sqlite",
			ImmutableIndexBytes:  1,
			ImmutableIndexSHA256: fmt.Sprintf("%064x", index+1000),
		}
		manifestBytes, err := json.Marshal(manifest)
		require.NoError(t, err)
		manifest.Checksum = resourceFixtureHash(manifestBytes)
		manifestFileBytes, err := json.MarshalIndent(manifest, "", "  ")
		require.NoError(t, err)
		manifestFileDigest := resourceFixtureHash(manifestFileBytes)
		rows = append(rows, experiment.Record{
			Source: "explorer", Session: 0, Kind: "snapshot.verified",
			Data: fixtureJSON(t, map[string]any{
				"id":                   label,
				"snapshot_id":          id,
				"manifest":             manifest,
				"manifest_sha256":      manifestFileDigest,
				"scheduled_chain_slot": slot,
				"trigger_chain_slot":   slot,
				"completion_boundary":  "dingo_durable_manifest_verified",
			}),
		})
		if index >= int(policy.Retention) {
			rows = append(rows, experiment.Record{
				Source: "explorer", Session: 0,
				Kind: "snapshot.retention.deleted",
				Data: fixtureJSON(t, map[string]any{
					"snapshot_id": ids[index-int(policy.Retention)],
					"deleted_at":  time.Unix(int64(index+1), 1).UTC(),
				}),
			})
		}
	}
	return rows
}

func preparedChainSyncRecordingFixture(
	t *testing.T,
	edit func([]experiment.Record) []experiment.Record,
) string {
	t.Helper()
	directory := t.TempDir()
	profile, input, digest := preparedChainSyncProfileFixture(t, directory)
	config := filepath.Join(directory, "config.json")
	topology := filepath.Join(directory, "topology.json")
	require.NoError(
		t,
		os.WriteFile(config, []byte(`{"network":"mainnet"}`), 0o600),
	)
	require.NoError(
		t,
		os.WriteFile(topology, []byte(`{"Producers":[]}`), 0o600),
	)
	configDigest, err := experiment.FileSHA256(config)
	require.NoError(t, err)
	topologyDigest, err := experiment.FileSHA256(topology)
	require.NoError(t, err)
	return resourceRecordingFixtureAt(
		t,
		directory,
		false,
		func(rows []experiment.Record) []experiment.Record {
			rows = pairedResourceFixture(t, rows)
			var template struct {
				Identity experiment.ProcessIdentity `json:"identity"`
				Spec     experiment.ProcessSpec     `json:"spec"`
			}
			for _, row := range rows {
				if row.Source == "node" && row.Kind == "process.start" {
					require.NoError(t, json.Unmarshal(row.Data, &template))
					break
				}
			}
			require.NotZero(t, template.Identity.PID)
			makeProcess := func(
				name string,
				pid int,
				startTicks uint64,
				gate bool,
			) (experiment.ProcessSpec, experiment.ProcessIdentity) {
				spec := template.Spec
				spec.Name = name
				spec.Directory = directory
				spec.StateDirectory = filepath.Join(directory, name)
				spec.StartGate = gate
				spec.InputFiles = map[string]string{
					input: digest, config: configDigest, topology: topologyDigest,
				}
				identity := template.Identity
				identity.PID = pid
				identity.StartTicks = startTicks
				identity.WorkingDirectory = directory
				identity.Arguments = append(
					[]string{spec.Executable},
					spec.Arguments...,
				)
				return spec, identity
			}
			serverSpec, serverIdentity := makeProcess(
				"server", 20, 30, false,
			)
			explorerSpec, explorerIdentity := makeProcess(
				"explorer", 21, 31, true,
			)
			makeNode := func(
				spec experiment.ProcessSpec,
				address string,
			) resourceNodePlan {
				node := resourceNodePlan{
					Process: spec, Mode: "managed", StatePolicy: "fresh",
					NtC: filepath.Join(directory, spec.Name+".socket"),
				}
				node.Endpoint.Name = spec.Name
				node.Endpoint.Address = address
				node.Endpoint.IsDingo = true
				node.Eligible = spec.Name == "explorer"
				return node
			}
			plan := resourcePlan{
				ArtifactDirectory: directory,
				Version:           1,
				ID:                "prepared-chainsync-fixture",
				NetworkMagic:      764824073,
				MeasurementNS:     profile.MeasurementNS,
				ReadinessNS:       int64(time.Second),
				DrainNS:           int64(time.Second),
				HostCachePolicy:   "uncontrolled",
				Nodes: []resourceNodePlan{
					makeNode(serverSpec, "127.0.0.1:3001"),
					makeNode(explorerSpec, "127.0.0.1:3002"),
				},
				Workload:  "chainsync",
				IOProfile: &profile,
				ChainSyncPrepared: &resourceChainSyncPreparedPlan{
					ChainDBServer: "server", Explorer: "explorer",
				},
			}
			roles := preparedChainSyncRoles{
				ChainDBServer: profile.ChainSync.ChainDBServer.CertifiedPrefix,
				Explorer:      profile.ChainSync.Explorer.CertifiedPrefix,
			}
			point := profile.ChainSync.ChainDBServer.CertifiedPrefix.Tip
			measurement := preparedChainSyncMeasurement{
				Target: point, NtNObserved: point, NtCObserved: point,
				DurationNS: int64(3 * time.Second),
			}
			var (
				collectorPrefix, collectorSamples, collectorFinal []experiment.Record
				hostFinal, start, end                             experiment.Record
				serverPrefix, serverSamples, serverFinal          []experiment.Record
				explorerPrefix, explorerSamples, explorerFinal    []experiment.Record
				serverStreams, explorerStreams                    []experiment.Record
			)
			for _, row := range rows[1:] {
				if row.Kind == "trial.measurement.start" ||
					row.Kind == "trial.measurement.end" {
					var boundary experiment.MeasurementBoundary
					require.NoError(t, json.Unmarshal(row.Data, &boundary))
					boundary.DurationNS = profile.MeasurementNS
					row.Data = fixtureJSON(t, boundary)
				}
				switch {
				case row.Source == "controller" && row.Kind == "trial.measurement.start":
					start = row
				case row.Source == "controller" && row.Kind == "trial.measurement.end":
					end = row
				case row.Kind == "host.clock.final":
					hostFinal = row
				case row.Source == "benchmark-collector" && row.Kind == "resource.sample":
					collectorSamples = append(collectorSamples, row)
				case row.Source == "benchmark-collector" && row.Kind == "resource.sampler.final":
					collectorFinal = append(collectorFinal, row)
				case row.Source == "benchmark-collector" ||
					row.Source == "controller" && row.Kind == "collector.declaration":
					collectorPrefix = append(collectorPrefix, row)
				case row.Source == "node" || strings.HasPrefix(row.Source, "node."):
					serverRow := preparedChainSyncNodeRow(
						t,
						directory,
						row,
						"server",
						serverSpec,
						serverIdentity,
					)
					explorerRow := preparedChainSyncNodeRow(
						t,
						directory,
						row,
						"explorer",
						explorerSpec,
						explorerIdentity,
					)
					switch row.Kind {
					case "process.start", "resource.sampler.start":
						serverPrefix = append(serverPrefix, serverRow)
						explorerPrefix = append(explorerPrefix, explorerRow)
					case "resource.sample":
						serverSamples = append(serverSamples, serverRow)
						explorerSamples = append(explorerSamples, explorerRow)
					case "resource.sampler.final":
						serverFinal = append(serverFinal, serverRow)
						explorerFinal = append(explorerFinal, explorerRow)
					default:
						serverStreams = append(serverStreams, serverRow)
						explorerStreams = append(
							explorerStreams,
							explorerRow,
						)
					}
				}
			}
			require.NotEmpty(t, collectorSamples)
			require.NotEmpty(t, serverSamples)
			require.NotEmpty(t, explorerSamples)
			prepared := experiment.Record{
				Source: "controller", Kind: "trial.prepared",
				Data: fixtureJSON(t, roles),
			}
			ready := experiment.Record{
				Source: "controller", Kind: "trial.ready",
				Data: fixtureJSON(t, roles),
			}
			completion := experiment.Record{
				Source: "controller",
				Kind:   "trial.measurement.chainsync_prepared",
				Data:   fixtureJSON(t, measurement),
			}
			result := []experiment.Record{{
				Source: "controller", Kind: "trial.preparation",
				Data: fixturePreparedPlanJSON(t, plan),
			}}
			result = append(result, collectorPrefix...)
			result = append(result, collectorSamples[0], prepared)
			result = append(result, serverPrefix...)
			result = append(result, serverSamples[0])
			result = append(result, explorerPrefix...)
			result = append(result, explorerSamples[0], ready, start)
			result = append(result, collectorSamples[1:]...)
			result = append(result, serverSamples[1:]...)
			result = append(result, explorerSamples[1:]...)
			result = append(
				result,
				preparedChainSyncSnapshotRows(t, profile)...,
			)
			result = append(result, completion, end)
			result = append(result, serverFinal...)
			result = append(result, explorerFinal...)
			result = append(result, collectorFinal...)
			result = append(result, serverStreams...)
			result = append(result, explorerStreams...)
			result = append(result, hostFinal)
			if edit != nil {
				result = edit(result)
			}
			return result
		},
	)
}

func TestPreparedChainSyncRecordingRequiresCompleteTruthfulLifecycle(
	t *testing.T,
) {
	t.Parallel()
	valid := preparedChainSyncRecordingFixture(t, nil)
	result, err := ReadResourceRecording(valid)
	require.NoError(t, err)
	require.Len(t, result.Nodes, 2)
	require.NotNil(t, result.Collector)
	require.NotNil(t, result.HostClock)
	require.NotNil(t, result.IOSnapshotSchedule)
	require.Len(t, result.IOSnapshotSchedule.Slots, 51)
	require.NoError(t, WriteResourceRecording(valid))
	_, err = os.Stat(filepath.Join(valid, "resources.json"))
	require.NoError(t, err)
	replayRoot := t.TempDir()
	for _, name := range []string{
		"resolved-chainsync-profile.json",
		"config.json",
		"topology.json",
	} {
		raw, readErr := os.ReadFile(filepath.Join(valid, name))
		require.NoError(t, readErr)
		require.NoError(
			t,
			os.WriteFile(filepath.Join(replayRoot, name), raw, 0o600),
		)
	}
	replayed, err := readResourceRecording(valid, replayRoot)
	require.NoError(t, err)
	require.Len(t, replayed.Nodes, 2)

	for _, name := range []string{
		"relative process input",
		"malformed process input digest",
		"reserved controller gate argument",
		"wrong config bytes",
		"wrong topology bytes",
		"missing preparation",
		"mutated preparation",
		"missing readiness",
		"mutated readiness",
		"generic peer",
		"generic generator",
		"generic generator prelaunch",
		"generic action",
		"generic genesis baseline",
		"generic IO analysis",
		"generic Plutus check",
		"generic body archive",
		"generic termination",
		"generic UTC requirement",
		"generic stability requirement",
		"generic body queue",
		"generic initial UTxO requirement",
		"generic stake delegators",
		"generic minimum blocks",
		"generic epoch transitions",
		"actual NtN point",
		"actual NtC point",
		"process before preparation",
		"readiness before baseline",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := preparedChainSyncRecordingFixture(
				t,
				func(rows []experiment.Record) []experiment.Record {
					find := func(kind string) int {
						return slices.IndexFunc(
							rows,
							func(row experiment.Record) bool {
								return row.Kind == kind
							},
						)
					}
					remove := func(index int) []experiment.Record {
						require.NotEqual(t, -1, index)
						return append(rows[:index], rows[index+1:]...)
					}
					mutateRoles := func(kind string) {
						index := find(kind)
						require.NotEqual(t, -1, index)
						var roles preparedChainSyncRoles
						require.NoError(
							t,
							json.Unmarshal(rows[index].Data, &roles),
						)
						roles.Explorer.Tip.Hash = strings.Repeat("f", 64)
						rows[index].Data = fixtureJSON(t, roles)
					}
					mutatePlan := func(change func(*resourcePlan)) {
						index := find("trial.preparation")
						require.NotEqual(t, -1, index)
						var plan resourcePlan
						require.NoError(
							t,
							json.Unmarshal(rows[index].Data, &plan),
						)
						change(&plan)
						rows[index].Data = fixturePreparedPlanJSON(t, plan)
					}
					mutateNodeProcess := func(
						change func(*experiment.ProcessSpec),
					) {
						var updated experiment.ProcessSpec
						mutatePlan(func(plan *resourcePlan) {
							change(&plan.Nodes[0].Process)
							updated = plan.Nodes[0].Process
						})
						index := slices.IndexFunc(
							rows,
							func(row experiment.Record) bool {
								return row.Source == updated.Name &&
									row.Kind == "process.start"
							},
						)
						require.NotEqual(t, -1, index)
						var process struct {
							Identity experiment.ProcessIdentity `json:"identity"`
							Spec     experiment.ProcessSpec     `json:"spec"`
						}
						require.NoError(
							t,
							json.Unmarshal(rows[index].Data, &process),
						)
						process.Spec = updated
						process.Identity.Arguments = append(
							[]string{updated.Executable},
							updated.Arguments...,
						)
						rows[index].Data = fixtureJSON(t, process)
						for rowIndex := range rows {
							if rows[rowIndex].Source != updated.Name ||
								rows[rowIndex].Kind != "resource.sample" {
								continue
							}
							var sample experiment.ResourceSample
							require.NoError(
								t,
								json.Unmarshal(rows[rowIndex].Data, &sample),
							)
							sample.Identity = process.Identity
							rows[rowIndex].Data = fixtureJSON(t, sample)
						}
					}
					inputPath := func(base string) string {
						index := find("trial.preparation")
						require.NotEqual(t, -1, index)
						var plan resourcePlan
						require.NoError(
							t,
							json.Unmarshal(rows[index].Data, &plan),
						)
						for path := range plan.Nodes[0].Process.InputFiles {
							if filepath.Base(path) == base {
								return path
							}
						}
						t.Fatalf("missing process input %q", base)
						return ""
					}
					switch name {
					case "relative process input":
						mutateNodeProcess(
							func(process *experiment.ProcessSpec) {
								path := ""
								for candidate := range process.InputFiles {
									if filepath.Base(
										candidate,
									) == "config.json" {
										path = candidate
									}
								}
								require.NotEmpty(t, path)
								digest := process.InputFiles[path]
								delete(process.InputFiles, path)
								process.InputFiles["config.json"] = digest
							},
						)
					case "malformed process input digest":
						mutateNodeProcess(
							func(process *experiment.ProcessSpec) {
								process.InputFiles[filepath.Join(
									process.Directory,
									"malformed.input",
								)] = strings.Repeat("g", 64)
							},
						)
					case "reserved controller gate argument":
						mutateNodeProcess(
							func(process *experiment.ProcessSpec) {
								process.Arguments = append(
									process.Arguments,
									"--controller-start-gate=reserved",
								)
							},
						)
					case "wrong config bytes":
						require.NoError(
							t,
							os.WriteFile(
								inputPath("config.json"),
								[]byte("changed"),
								0o600,
							),
						)
					case "wrong topology bytes":
						require.NoError(
							t,
							os.WriteFile(
								inputPath("topology.json"),
								[]byte("changed"),
								0o600,
							),
						)
					case "missing preparation":
						return remove(find("trial.prepared"))
					case "mutated preparation":
						mutateRoles("trial.prepared")
					case "missing readiness":
						return remove(find("trial.ready"))
					case "mutated readiness":
						mutateRoles("trial.ready")
					case "generic peer":
						mutatePlan(func(plan *resourcePlan) {
							plan.Peer = &experiment.PeerPlan{}
						})
					case "generic generator":
						mutatePlan(func(plan *resourcePlan) {
							plan.Generator = &experiment.GeneratorPlan{}
						})
					case "generic generator prelaunch":
						mutatePlan(func(plan *resourcePlan) {
							plan.GeneratorPrelaunch = &resourceGeneratorPrelaunchPlan{}
						})
					case "generic action":
						mutatePlan(func(plan *resourcePlan) {
							plan.Actions = []runtimeAction{{Kind: "snapshot"}}
						})
					case "generic genesis baseline":
						mutatePlan(func(plan *resourcePlan) {
							plan.GeneratedGenesisBaseline = &resourceGeneratedGenesisBaselinePlan{}
						})
					case "generic IO analysis":
						mutatePlan(func(plan *resourcePlan) {
							plan.IOAnalysis = &experiment.IOAnalysisPlan{}
						})
					case "generic Plutus check":
						mutatePlan(func(plan *resourcePlan) {
							plan.Plutus = []json.RawMessage{
								json.RawMessage(`{}`),
							}
						})
					case "generic body archive":
						mutatePlan(func(plan *resourcePlan) {
							plan.BodyArchive = []experiment.BlockArtifact{{}}
						})
					case "generic termination":
						mutatePlan(func(plan *resourcePlan) {
							target := uint64(42)
							plan.Termination = &experiment.ChainTermination{
								SlotSynced: &target,
							}
						})
					case "generic UTC requirement":
						mutatePlan(func(plan *resourcePlan) {
							plan.RequireUTC = true
							plan.ClockUncertaintyNS = 1
						})
					case "generic stability requirement":
						mutatePlan(func(plan *resourcePlan) {
							plan.StabilityBlocks = 1
						})
					case "generic body queue":
						mutatePlan(func(plan *resourcePlan) {
							plan.BodyQueueCapacity = 1
						})
					case "generic initial UTxO requirement":
						mutatePlan(func(plan *resourcePlan) {
							plan.MinimumInitialUTxOEntries = 1
						})
					case "generic stake delegators":
						mutatePlan(func(plan *resourcePlan) {
							plan.GeneratedStakeDelegators = 1
						})
					case "generic minimum blocks":
						mutatePlan(func(plan *resourcePlan) {
							plan.MinimumNewBlocks = 1
						})
					case "generic epoch transitions":
						mutatePlan(func(plan *resourcePlan) {
							plan.MinimumEpochTransitions = 1
						})
					case "actual NtN point", "actual NtC point":
						index := find(
							"trial.measurement.chainsync_prepared",
						)
						require.NotEqual(t, -1, index)
						var measured preparedChainSyncMeasurement
						require.NoError(
							t,
							json.Unmarshal(rows[index].Data, &measured),
						)
						if name == "actual NtN point" {
							measured.NtNObserved.Hash = strings.Repeat("e", 64)
						} else {
							measured.NtCObserved.Hash = strings.Repeat("e", 64)
						}
						rows[index].Data = fixtureJSON(t, measured)
					case "process before preparation":
						prepared := find("trial.prepared")
						process := slices.IndexFunc(
							rows,
							func(row experiment.Record) bool {
								return row.Kind == "process.start"
							},
						)
						require.NotEqual(t, -1, prepared)
						require.NotEqual(t, -1, process)
						rows[prepared], rows[process] = rows[process], rows[prepared]
					case "readiness before baseline":
						ready := find("trial.ready")
						baseline := slices.IndexFunc(
							rows,
							func(row experiment.Record) bool {
								return row.Source == "explorer" &&
									row.Kind == "resource.sample"
							},
						)
						require.NotEqual(t, -1, ready)
						require.NotEqual(t, -1, baseline)
						rows[ready], rows[baseline] = rows[baseline], rows[ready]
					}
					return rows
				},
			)
			result, err := ReadResourceRecording(directory)
			require.Error(t, err)
			require.Nil(t, result)
			require.NoFileExists(t, filepath.Join(directory, "resources.json"))
		})
	}
}

// referenceChainSyncTargetBlockHex is the exact mainnet Byron block at the
// certified early-Byron target, retrieved through NtN block fetch. Its decoded
// header hash is 2a5fd14ba10583ba912ec75e03f24179d187ab7f37dcf769558952c954af2b22.
const referenceChainSyncTargetBlockHex = `83851a2d964a095820327fec77eb58082c55a16792d5cf9c651e5963273992a86022a74f03afb2f32084830058200e5751c026e543b2e8ab2eb06099daa1d1e5df47778f7787faab45cdf12fe3a85820afc0da64183bf2664f3d4eec7238d524ba607faeeab24fc100eb861dba69971b83025820d36a2619a672494604e11bb447cbcf5231e9f2ba25c2169177edc941bd50ad6c5820d36a2619a672494604e11bb447cbcf5231e9f2ba25c2169177edc941bd50ad6c5820afc0da64183bf2664f3d4eec7238d524ba607faeeab24fc100eb861dba69971b58204e66280cd94d591072349bec0a3090a53aa945562efb6d08d56e53654b0e409884820a19545f5840993a8f056d2d3e50b0ac60139f10df8f8123d5f7c4817b40dac2b5dd8aa94a82e8536832e6312ddfc0787d7b5310c815655ada4fdbcf6b12297d4458eccc2dfb811a00039fff82028284005840993a8f056d2d3e50b0ac60139f10df8f8123d5f7c4817b40dac2b5dd8aa94a82e8536832e6312ddfc0787d7b5310c815655ada4fdbcf6b12297d4458eccc2dfb584089c29f8c4af27b7accbe589747820134ebbaa1caf3ce949270a3d0c7dcfd541b1def326d2ef0db780341c9e261f04890cdeef1f9c99f6d90b8edca7d3cfc09885840496b29b5c57e8ac7cffc6e8b5e40b3d260e407ad4d09792decb0a22d54da7f8828265688a18aa1a5c76d9e7477a5f4a650501409fdcd3855b300fd2e2bc3c6055840edbc87756ae902dcd2cffd66159c18f72a149cfaf9fd0e5f71bdebdfab14f6a56f77d1d7a1ac0af6156920f0c688bed88cf996b3c48d3bd00d86e7b78ec3320c8483000000826a63617264616e6f2d736c02a058204ba92aa320c60acc9ad7b9a64f2eda55c4d2ec28e604faf186708b4f0c4e8edf849fff8302a0d90102809fff82809fff81a0`

func referenceChainSyncRecordingFixture(
	t *testing.T,
	edit func([]experiment.Record) []experiment.Record,
) string {
	t.Helper()
	directory := t.TempDir()
	profile, input, digest := chainSyncProfileFixture(
		t,
		directory,
		"chainsync-early-byron",
	)
	return resourceRecordingFixtureAt(
		t,
		directory,
		false,
		func(rows []experiment.Record) []experiment.Record {
			rows = pairedResourceFixture(t, rows)
			var template struct {
				Identity experiment.ProcessIdentity `json:"identity"`
				Spec     experiment.ProcessSpec     `json:"spec"`
			}
			for _, row := range rows {
				if row.Source == "node" && row.Kind == "process.start" {
					require.NoError(t, json.Unmarshal(row.Data, &template))
					break
				}
			}
			require.NotZero(t, template.Identity.PID)
			makeProcess := func(
				name string,
				pid int,
				startTicks uint64,
			) (experiment.ProcessSpec, experiment.ProcessIdentity) {
				spec := template.Spec
				spec.Name = name
				spec.Directory = directory
				spec.StateDirectory = filepath.Join(directory, name)
				spec.Arguments = []string{"--config", input}
				spec.InputFiles = map[string]string{input: digest}
				identity := template.Identity
				identity.PID = pid
				identity.StartTicks = startTicks
				identity.WorkingDirectory = directory
				identity.Arguments = append(
					[]string{spec.Executable},
					spec.Arguments...,
				)
				return spec, identity
			}
			tracerSpec, tracerIdentity := makeProcess(
				"reference-tracer",
				19,
				29,
			)
			serverSpec, serverIdentity := makeProcess(
				"node-0",
				20,
				30,
			)
			explorerSpec, explorerIdentity := makeProcess(
				"explorer",
				21,
				31,
			)
			explorerSpec.WaitBeforeReap = true
			makeNode := func(
				spec experiment.ProcessSpec,
				address string,
			) resourceNodePlan {
				node := resourceNodePlan{
					Process: spec, Mode: "managed", StatePolicy: "fresh",
					NtC: filepath.Join(directory, spec.Name+".socket"),
				}
				node.Endpoint.Name = spec.Name
				node.Endpoint.Address = address
				node.Endpoint.IsReference = true
				node.Eligible = spec.Name == "explorer"
				return node
			}
			plan := resourcePlan{
				ArtifactDirectory: directory,
				Version:           1,
				ID:                "reference-chainsync-fixture",
				NetworkMagic:      764824073,
				MeasurementNS:     profile.MeasurementNS,
				ReadinessNS:       int64(time.Second),
				DrainNS:           int64(time.Second),
				HostCachePolicy:   "uncontrolled",
				Nodes: []resourceNodePlan{
					makeNode(serverSpec, "127.0.0.1:3001"),
					makeNode(explorerSpec, "127.0.0.1:3002"),
				},
				Workload:  "chainsync",
				IOProfile: &profile,
				ChainSyncReference: &experiment.ChainSyncReferencePlan{
					Tracer: tracerSpec, ChainDBServer: "node-0", Explorer: "explorer",
				},
			}
			var (
				collectorPrefix, collectorSamples, collectorFinal []experiment.Record
				collectorFinalCounter                             experiment.Record
				hostFinal, start, end                             experiment.Record
				tracerPrefix, tracerSamples, tracerFinal          []experiment.Record
				tracerFinalCounter                                experiment.Record
				serverPrefix, serverSamples, serverFinal          []experiment.Record
				serverFinalCounter                                experiment.Record
				explorerPrefix, explorerSamples, explorerFinal    []experiment.Record
				explorerFinalCounter                              experiment.Record
				tracerStreams, serverStreams, explorerStreams     []experiment.Record
			)
			for _, row := range rows[1:] {
				if row.Kind == "trial.measurement.start" ||
					row.Kind == "trial.measurement.end" {
					var boundary experiment.MeasurementBoundary
					require.NoError(t, json.Unmarshal(row.Data, &boundary))
					boundary.DurationNS = profile.MeasurementNS
					row.Data = fixtureJSON(t, boundary)
				}
				switch {
				case row.Source == "controller" && row.Kind == "trial.measurement.start":
					start = row
				case row.Source == "controller" && row.Kind == "trial.measurement.end":
					end = row
				case row.Kind == "host.clock.final":
					hostFinal = row
				case row.Source == "benchmark-collector" && row.Kind == "resource.sample":
					collectorSamples = append(collectorSamples, row)
				case row.Source == "benchmark-collector" && row.Kind == "resource.sampler.final":
					collectorFinal = append(collectorFinal, row)
				case row.Source == "benchmark-collector" ||
					row.Source == "controller" && row.Kind == "collector.declaration":
					collectorPrefix = append(collectorPrefix, row)
				case row.Source == "node" || strings.HasPrefix(row.Source, "node."):
					copies := []struct {
						name     string
						spec     experiment.ProcessSpec
						identity experiment.ProcessIdentity
						prefix   *[]experiment.Record
						samples  *[]experiment.Record
						final    *[]experiment.Record
						streams  *[]experiment.Record
					}{
						{"reference-tracer", tracerSpec, tracerIdentity, &tracerPrefix, &tracerSamples, &tracerFinal, &tracerStreams},
						{"node-0", serverSpec, serverIdentity, &serverPrefix, &serverSamples, &serverFinal, &serverStreams},
						{"explorer", explorerSpec, explorerIdentity, &explorerPrefix, &explorerSamples, &explorerFinal, &explorerStreams},
					}
					for _, copy := range copies {
						cloned := preparedChainSyncNodeRow(
							t,
							directory,
							row,
							copy.name,
							copy.spec,
							copy.identity,
						)
						switch row.Kind {
						case "process.start", "resource.sampler.start":
							*copy.prefix = append(*copy.prefix, cloned)
						case "resource.sample":
							*copy.samples = append(*copy.samples, cloned)
						case "resource.sampler.final":
							*copy.final = append(*copy.final, cloned)
						default:
							*copy.streams = append(*copy.streams, cloned)
						}
					}
				}
			}
			var endBoundary experiment.MeasurementBoundary
			require.NoError(t, json.Unmarshal(end.Data, &endBoundary))
			finalCounter := func(sampleRow experiment.Record) experiment.Record {
				var sample experiment.ResourceSample
				require.NoError(t, json.Unmarshal(sampleRow.Data, &sample))
				sample.CounterStartNS = sample.CounterEndNS + 10_000_000
				sample.CounterEndNS = sample.CounterStartNS + 10_000_000
				sample.ElapsedNS = sample.CounterEndNS
				sample.IntervalNS = 0
				sample.ReadNS = 10_000_000
				sample.Scheduled = sample.Scheduled.Add(20 * time.Millisecond)
				sample.At = sample.Scheduled.Add(10 * time.Millisecond)
				sample.Clock.At = sample.Scheduled
				if sample.HostClock != nil {
					sample.HostClock.BeforeNS += int64(20 * time.Millisecond)
					sample.HostClock.AfterNS += int64(20 * time.Millisecond)
					sample.HostClock.WallUTC = sample.HostClock.WallUTC.Add(
						20 * time.Millisecond,
					)
				}
				sampleRow.Kind = "resource.final_counter"
				sampleRow.Data = fixtureJSON(t, sample)
				return sampleRow
			}
			collectorFinalCounter = finalCounter(
				collectorSamples[len(collectorSamples)-1],
			)
			tracerFinalCounter = finalCounter(
				tracerSamples[len(tracerSamples)-1],
			)
			serverFinalCounter = finalCounter(
				serverSamples[len(serverSamples)-1],
			)
			explorerFinalCounter = finalCounter(
				explorerSamples[len(explorerSamples)-1],
			)
			var explorerTerminal experiment.ResourceSample
			require.NoError(
				t,
				json.Unmarshal(explorerFinalCounter.Data, &explorerTerminal),
			)
			explorerTerminal.Terminal = true
			explorerTerminal.GaugesCarried = true
			explorerFinalCounter.Data = fixtureJSON(t, explorerTerminal)
			ready := experiment.Record{
				Source: "controller", Kind: "trial.reference.ready",
				Data: fixtureJSON(t, experiment.ChainSyncReferenceReadiness{
					ChainDBServer: profile.ChainSync.ChainDBServer.CertifiedPrefix,
					Explorer:      profile.ChainSync.Explorer.CertifiedPrefix,
				}),
			}
			completion := experiment.Record{
				Source: "controller",
				Kind:   "trial.measurement.chainsync_reference",
				Data: fixtureJSON(t, experiment.ChainSyncReferenceMeasurement{
					Target:     profile.ChainSync.ChainDBServer.CertifiedPrefix.Tip,
					ObservedAt: endBoundary.Scheduled,
					DurationNS: endBoundary.ScheduledNS - 150_000_000,
				}),
			}
			var collectorIdentity experiment.ProcessIdentity
			for _, row := range collectorPrefix {
				if row.Kind != "process.attach" {
					continue
				}
				var attached struct {
					Identity experiment.ProcessIdentity `json:"identity"`
				}
				require.NoError(t, json.Unmarshal(row.Data, &attached))
				collectorIdentity = attached.Identity
			}
			require.NotZero(t, collectorIdentity.PID)
			observedAt := endBoundary.Scheduled
			target := profile.ChainSync.ChainDBServer.CertifiedPrefix.Tip
			targetHash, err := hex.DecodeString(target.Hash)
			require.NoError(t, err)
			blockCBOR, err := hex.DecodeString(referenceChainSyncTargetBlockHex)
			require.NoError(t, err)
			observerBlock, err := gledger.NewBlockFromCbor(
				1,
				blockCBOR,
			)
			require.NoError(t, err)
			observerHeader := experiment.RecordedBodyHeader{
				Slot:     observerBlock.SlotNumber(),
				Number:   observerBlock.BlockNumber(),
				Era:      observerBlock.Era().Name,
				Hash:     observerBlock.Hash().Bytes(),
				Parent:   observerBlock.PrevHash().Bytes(),
				BodySize: observerBlock.BlockBodySize(),
			}
			require.Equal(t, target.Slot, observerHeader.Slot)
			require.Equal(t, targetHash, observerHeader.Hash)
			hostClock := experiment.HostClockPair{
				BeforeNS: 1,
				AfterNS:  2,
				WallUTC:  observedAt.Add(10 * time.Millisecond),
			}
			clock := experiment.ClockQuality{
				At: observedAt.Add(20 * time.Millisecond), Synchronized: true,
				UncertaintyNS: 1,
			}
			evidence := referenceTargetEvidence{
				Source: "node-to-client", Endpoint: plan.Nodes[1].NtC,
				Session: 1, Occurrence: 1, Point: target,
				ObservedAt: observedAt, ObservedMonotonicNS: int64(time.Second),
				Controller: collectorIdentity,
				PeerCredentials: experiment.UnixPeerCredentials{
					PID: explorerIdentity.PID,
				},
				Process: explorerIdentity, ProcessGeneration: explorerSpec.Generation,
				HostClock: hostClock, Clock: clock,
			}
			selectedSource := "explorer.selected_chain"
			connect := experiment.Record{
				Source: selectedSource, Session: 1, Kind: "chain.connect_attempt",
				Occurrence: observedAt.Add(-300 * time.Millisecond),
				Data: fixtureJSON(t, map[string]any{
					"Name": "explorer", "Address": plan.Nodes[1].NtC,
					"IsReference": true,
				}),
			}
			connected := experiment.Record{
				Source: selectedSource, Session: 1, Kind: "chain.connected",
				Occurrence: observedAt.Add(-200 * time.Millisecond),
				Data:       fixtureJSON(t, map[string]any{}),
			}
			rollForward := experiment.Record{
				Source: selectedSource, Session: 1, Kind: "chain.roll_forward",
				Occurrence: observedAt,
				Data: fixtureJSON(t, map[string]any{
					"header":     observerHeader,
					"tip":        map[string]any{"slot": target.Slot, "hash": targetHash},
					"block_type": uint(1), "block_cbor": blockCBOR,
					"endpoint": plan.Nodes[1].NtC,
					"peer": map[string]any{
						"Credentials": evidence.PeerCredentials,
						"Process":     explorerIdentity,
					},
				}),
			}
			disconnect := experiment.Record{
				Source: selectedSource, Session: 1, Kind: "chain.disconnect",
				Occurrence: observedAt.Add(30 * time.Millisecond),
				Data: fixtureJSON(t, map[string]any{
					"error": "<nil>", "established": true,
				}),
			}
			exitedAt := observedAt.Add(100 * time.Millisecond)
			targetBoundary := experiment.Record{
				Source: selectedSource, Session: 1, Kind: "reference.target.final",
				Occurrence: exitedAt,
				Data: fixtureJSON(t, referenceTargetBoundary{
					Evidence: evidence, ExitedAt: exitedAt,
					ExitedMonotonicNS: evidence.ObservedMonotonicNS + int64(100*time.Millisecond),
				}),
			}
			result := []experiment.Record{{
				Source: "controller", Kind: "trial.preparation",
				Data: fixturePreparedPlanJSON(t, plan),
			}}
			result = append(result, collectorPrefix...)
			result = append(result, collectorSamples[0])
			result = append(result, tracerPrefix...)
			result = append(result, tracerSamples[0])
			result = append(result, serverPrefix...)
			result = append(result, serverSamples[0])
			result = append(result, explorerPrefix...)
			result = append(result, explorerSamples[0], ready, start, connect, connected)
			result = append(result, collectorSamples[1:]...)
			result = append(result, tracerSamples[1:]...)
			result = append(result, serverSamples[1:]...)
			result = append(result, explorerSamples[1:]...)
			result = append(result, rollForward, disconnect)
			result = append(
				result,
				collectorFinalCounter,
				tracerFinalCounter,
				serverFinalCounter,
				explorerFinalCounter,
			)
			result = append(result, tracerFinal...)
			result = append(result, serverFinal...)
			result = append(result, explorerFinal...)
			result = append(result, collectorFinal...)
			result = append(result, completion, end, targetBoundary)
			result = append(result, tracerStreams...)
			result = append(result, serverStreams...)
			result = append(result, explorerStreams...)
			result = append(result, hostFinal)
			if edit != nil {
				result = edit(result)
			}
			return result
		},
	)
}

func TestReferenceChainSyncRecordingRequiresTracerAndMeasurementEvidence(
	t *testing.T,
) {
	t.Parallel()
	valid := referenceChainSyncRecordingFixture(t, nil)
	result, err := ReadResourceRecording(valid)
	require.NoError(t, err)
	require.Len(t, result.Nodes, 2)
	require.NotNil(t, result.Tracer)
	require.Equal(t, "reference-tracer", result.Tracer.Name)
	require.False(t, result.Tracer.Eligible)
	require.NotNil(t, result.Collector)
	require.NotNil(t, result.ReferenceChainSyncTarget)
	require.EqualValues(t, 1, result.ReferenceChainSyncTarget.Session)
	require.EqualValues(t, 1, result.ReferenceChainSyncTarget.Occurrence)
	require.EqualValues(t, 1, result.ReferenceChainSyncTarget.ProcessGeneration)
	require.NotEmpty(t, result.ReferenceChainSyncTarget.Point.Hash)
	require.Less(
		t,
		result.ReferenceChainSyncTarget.TargetJournalSequence,
		result.ReferenceChainSyncTarget.BoundaryJournalSequence,
	)

	mutateTargetBoundary := func(
		rows []experiment.Record,
		mutate func(*referenceTargetBoundary),
	) []experiment.Record {
		for index := range rows {
			if rows[index].Kind != "reference.target.final" {
				continue
			}
			var boundary referenceTargetBoundary
			require.NoError(t, json.Unmarshal(rows[index].Data, &boundary))
			mutate(&boundary)
			rows[index].Data = fixtureJSON(t, boundary)
			return rows
		}
		panic("missing reference target boundary")
	}
	for _, test := range []struct {
		name    string
		kind    string
		message string
	}{
		{
			name: "missing tracer sampler final", kind: "resource.sampler.final",
			message: "reference ChainSync lifecycle lacks a completed final counter",
		},
		{
			name: "missing measurement completion", kind: "trial.measurement.chainsync_reference",
			message: "reference ChainSync completion lacks a positive bounded measurement window",
		},
		{
			name: "missing readiness", kind: "trial.reference.ready",
			message: "reference ChainSync measurement precedes readiness",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			directory := referenceChainSyncRecordingFixture(
				t,
				func(rows []experiment.Record) []experiment.Record {
					return slices.DeleteFunc(rows, func(row experiment.Record) bool {
						if test.kind == "resource.sampler.final" {
							return row.Source == "reference-tracer" && row.Kind == test.kind
						}
						return row.Kind == test.kind
					})
				},
			)
			_, err := ReadResourceRecording(directory)
			require.ErrorContains(t, err, test.message)
		})
	}

	for _, test := range []struct {
		name    string
		message string
		edit    func([]experiment.Record) []experiment.Record
	}{
		{
			name:    "missing selected target",
			message: "lacks sealed selected-chain evidence",
			edit: func(rows []experiment.Record) []experiment.Record {
				return slices.DeleteFunc(rows, func(row experiment.Record) bool {
					return row.Source == "explorer.selected_chain" &&
						row.Kind == "chain.roll_forward"
				})
			},
		},
		{
			name:    "missing target boundary",
			message: "lacks sealed selected-chain evidence",
			edit: func(rows []experiment.Record) []experiment.Record {
				return slices.DeleteFunc(rows, func(row experiment.Record) bool {
					return row.Source == "explorer.selected_chain" &&
						row.Kind == "reference.target.final"
				})
			},
		},
		{
			name:    "wrong explorer generation",
			message: "differs from its exact process generation",
			edit: func(rows []experiment.Record) []experiment.Record {
				return mutateTargetBoundary(rows, func(boundary *referenceTargetBoundary) {
					boundary.Evidence.ProcessGeneration++
				})
			},
		},
		{
			name:    "wrong target session",
			message: "differs from its exact process generation",
			edit: func(rows []experiment.Record) []experiment.Record {
				return mutateTargetBoundary(rows, func(boundary *referenceTargetBoundary) {
					boundary.Evidence.Session++
				})
			},
		},
		{
			name:    "wrong target occurrence",
			message: "differs from its exact process generation",
			edit: func(rows []experiment.Record) []experiment.Record {
				return mutateTargetBoundary(rows, func(boundary *referenceTargetBoundary) {
					boundary.Evidence.Occurrence++
				})
			},
		},
		{
			name:    "wrong target hash",
			message: "differs from its exact process generation",
			edit: func(rows []experiment.Record) []experiment.Record {
				return mutateTargetBoundary(rows, func(boundary *referenceTargetBoundary) {
					boundary.Evidence.Point.Hash = strings.Repeat("f", 64)
				})
			},
		},
		{
			name:    "invalid target block CBOR",
			message: "decode",
			edit: func(rows []experiment.Record) []experiment.Record {
				for index := range rows {
					if rows[index].Source != "explorer.selected_chain" ||
						rows[index].Kind != "chain.roll_forward" {
						continue
					}
					var fields map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(rows[index].Data, &fields))
					fields["block_cbor"] = json.RawMessage(`"/w=="`)
					rows[index].Data = fixtureJSON(t, fields)
					return rows
				}
				panic("missing reference target block")
			},
		},
		{
			name:    "target header differs from block CBOR",
			message: "header differs from its original full block CBOR",
			edit: func(rows []experiment.Record) []experiment.Record {
				for index := range rows {
					if rows[index].Source != "explorer.selected_chain" ||
						rows[index].Kind != "chain.roll_forward" {
						continue
					}
					var fields map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(rows[index].Data, &fields))
					var header experiment.RecordedBodyHeader
					require.NoError(t, json.Unmarshal(fields["header"], &header))
					header.BodySize++
					fields["header"] = fixtureJSON(t, header)
					rows[index].Data = fixtureJSON(t, fields)
					return rows
				}
				panic("missing reference target block")
			},
		},
		{
			name:    "contradictory target clock",
			message: "lacks qualified clock evidence",
			edit: func(rows []experiment.Record) []experiment.Record {
				return mutateTargetBoundary(rows, func(boundary *referenceTargetBoundary) {
					boundary.Evidence.Clock.Status = 0x40
				})
			},
		},
		{
			name:    "missing explorer final counter",
			message: "lacks a completed final counter",
			edit: func(rows []experiment.Record) []experiment.Record {
				return slices.DeleteFunc(rows, func(row experiment.Record) bool {
					return row.Source == "explorer" &&
						row.Kind == "resource.final_counter"
				})
			},
		},
		{
			name:    "explorer final counter is not terminal",
			message: "invalid identity, bracket or quality",
			edit: func(rows []experiment.Record) []experiment.Record {
				for index := range rows {
					if rows[index].Source != "explorer" ||
						rows[index].Kind != "resource.final_counter" {
						continue
					}
					var sample experiment.ResourceSample
					require.NoError(t, json.Unmarshal(rows[index].Data, &sample))
					sample.Terminal = false
					rows[index].Data = fixtureJSON(t, sample)
					return rows
				}
				panic("missing explorer final counter")
			},
		},
		{
			name:    "explorer sampler final follows measurement",
			message: "final counter does not bracket measurement end",
			edit: func(rows []experiment.Record) []experiment.Record {
				final := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Source == "explorer" &&
						row.Kind == "resource.sampler.final"
				})
				measurement := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Kind == "trial.measurement.chainsync_reference"
				})
				if final < 0 || measurement < 0 {
					panic("missing explorer final or measurement")
				}
				row := rows[final]
				rows = slices.Delete(rows, final, final+1)
				measurement = slices.IndexFunc(rows, func(candidate experiment.Record) bool {
					return candidate.Kind == "trial.measurement.chainsync_reference"
				})
				return slices.Insert(rows, measurement+1, row)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			directory := referenceChainSyncRecordingFixture(t, test.edit)
			_, err := ReadResourceRecording(directory)
			require.ErrorContains(t, err, test.message)
		})
	}
}

func TestPreparedChainSyncRecordingRejectsInexactSnapshotLifecycle(
	t *testing.T,
) {
	t.Parallel()
	indexes := func(rows []experiment.Record, kind string) []int {
		result := []int{}
		for index := range rows {
			if rows[index].Kind == kind {
				result = append(result, index)
			}
		}
		return result
	}
	remove := func(rows []experiment.Record, index int) []experiment.Record {
		return append(rows[:index], rows[index+1:]...)
	}
	insertBeforeCompletion := func(
		rows []experiment.Record,
		row experiment.Record,
	) []experiment.Record {
		index := slices.IndexFunc(rows, func(candidate experiment.Record) bool {
			return candidate.Kind == "trial.measurement.chainsync_prepared"
		})
		require.NotEqual(t, -1, index)
		rows = append(rows, experiment.Record{})
		copy(rows[index+1:], rows[index:])
		rows[index] = row
		return rows
	}
	for _, test := range []struct {
		name   string
		mutate func([]experiment.Record) []experiment.Record
	}{
		{
			name: "missing verification",
			mutate: func(rows []experiment.Record) []experiment.Record {
				return remove(rows, indexes(rows, "snapshot.verified")[0])
			},
		},
		{
			name: "mutated verification",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := indexes(rows, "snapshot.verified")[0]
				var data map[string]any
				require.NoError(t, json.Unmarshal(rows[index].Data, &data))
				data["manifest_sha256"] = strings.Repeat("g", 64)
				rows[index].Data = fixtureJSON(t, data)
				return rows
			},
		},
		{
			name: "wrong valid manifest digest",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := indexes(rows, "snapshot.verified")[0]
				var data map[string]any
				require.NoError(t, json.Unmarshal(rows[index].Data, &data))
				data["manifest_sha256"] = strings.Repeat("0", 64)
				rows[index].Data = fixtureJSON(t, data)
				return rows
			},
		},
		{
			name: "mutated manifest",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := indexes(rows, "snapshot.verified")[0]
				var data map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(rows[index].Data, &data))
				var manifest map[string]any
				require.NoError(t, json.Unmarshal(data["manifest"], &manifest))
				manifest["name"] = "wrong-label"
				data["manifest"] = fixtureJSON(t, manifest)
				rows[index].Data = fixtureJSON(t, data)
				return rows
			},
		},
		{
			name: "reordered verification",
			mutate: func(rows []experiment.Record) []experiment.Record {
				found := indexes(rows, "snapshot.verified")
				rows[found[0]].Data, rows[found[1]].Data =
					rows[found[1]].Data, rows[found[0]].Data
				return rows
			},
		},
		{
			name: "extra verification",
			mutate: func(rows []experiment.Record) []experiment.Record {
				return insertBeforeCompletion(
					rows,
					rows[indexes(rows, "snapshot.verified")[0]],
				)
			},
		},
		{
			name: "missing deletion",
			mutate: func(rows []experiment.Record) []experiment.Record {
				return remove(
					rows,
					indexes(rows, "snapshot.retention.deleted")[0],
				)
			},
		},
		{
			name: "mutated deletion",
			mutate: func(rows []experiment.Record) []experiment.Record {
				index := indexes(rows, "snapshot.retention.deleted")[0]
				var data map[string]any
				require.NoError(t, json.Unmarshal(rows[index].Data, &data))
				data["snapshot_id"] = "wrong-snapshot"
				rows[index].Data = fixtureJSON(t, data)
				return rows
			},
		},
		{
			name: "reordered deletion",
			mutate: func(rows []experiment.Record) []experiment.Record {
				found := indexes(rows, "snapshot.retention.deleted")
				rows[found[0]].Data, rows[found[1]].Data =
					rows[found[1]].Data, rows[found[0]].Data
				return rows
			},
		},
		{
			name: "extra deletion",
			mutate: func(rows []experiment.Record) []experiment.Record {
				return insertBeforeCompletion(
					rows,
					rows[indexes(rows, "snapshot.retention.deleted")[0]],
				)
			},
		},
		{
			name: "completion before snapshot evidence",
			mutate: func(rows []experiment.Record) []experiment.Record {
				completion := slices.IndexFunc(
					rows,
					func(row experiment.Record) bool {
						return row.Kind ==
							"trial.measurement.chainsync_prepared"
					},
				)
				firstSnapshot := indexes(rows, "snapshot.verified")[0]
				require.Greater(t, completion, firstSnapshot)
				row := rows[completion]
				rows = remove(rows, completion)
				rows = append(rows, experiment.Record{})
				copy(rows[firstSnapshot+1:], rows[firstSnapshot:])
				rows[firstSnapshot] = row
				return rows
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			directory := preparedChainSyncRecordingFixture(t, test.mutate)
			_, err := ReadResourceRecording(directory)
			require.Error(t, err)
			require.Error(t, WriteResourceRecording(directory))
			_, statErr := os.Stat(filepath.Join(directory, "resources.json"))
			require.ErrorIs(t, statErr, os.ErrNotExist)
		})
	}
}

func TestResourceRecordingReducesNativeAndReferenceCounters(t *testing.T) {
	t.Parallel()
	for _, native := range []bool{false, true} {
		result, err := ReadResourceRecording(
			resourceRecordingFixture(t, native, nil),
		)
		require.NoError(t, err)
		require.Len(t, result.Nodes, 1)
		node := result.Nodes[0]
		require.Len(t, node.Samples, 5)
		require.Len(t, node.Intervals, 4)
		require.NotNil(t, node.WholeNodeCPU)
		require.Equal(t, result.Window, node.WholeNodeCPU.Window)
		require.Equal(t, 1.0, node.WholeNodeCPU.LowerSeconds)
		require.Equal(t, 2.0, node.WholeNodeCPU.UpperSeconds)
		require.Equal(t, "node", node.WholeNodeCPU.Start.Lower.Identity.Source)
		require.Equal(
			t,
			MeasurementWindow{StartNS: 150_000_000, EndNS: 3_150_000_000},
			result.Window,
		)
		for i, where := range []string{"boundary", "inside", "inside", "boundary"} {
			require.Equal(t, where, node.Intervals[i].Location)
			require.Equal(t, 0.5, node.Intervals[i].CPUSeconds)
			require.EqualValues(t, 1000, node.Intervals[i].ReadBytes.Delta)
		}
		require.False(
			t,
			node.Samples[0].Sample.Clock.Synchronized,
			"local resource rates do not claim UTC qualification",
		)
		require.EqualValues(
			t,
			100_000_000,
			node.Intervals[0].Before.Read.StartNS,
			"sampler time must be translated to the controller origin",
		)
		if native {
			require.Len(t, node.Snapshots, 1)
			require.True(t, node.Snapshots[0].Finalized)
			require.EqualValues(t, 5_000_000, node.Snapshots[0].DurationNS)
			require.Equal(
				t,
				&SnapshotPoint{
					Slot:   42,
					Number: 7,
					Hash:   strings.Repeat("b", 64),
				},
				node.Snapshots[0].Point,
			)
		} else {
			require.Empty(t, node.Snapshots)
		}
		raw, err := json.Marshal(result)
		require.NoError(t, err)
		var decoded ResourceRecording
		require.NoError(t, json.Unmarshal(raw, &decoded))
		require.Equal(t, *result, decoded)
	}
}

func TestGenericResourceRecordingRequiresReadinessBeforeMeasurement(
	t *testing.T,
) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		mutate func(*testing.T, []experiment.Record) []experiment.Record
		want   string
	}{
		{
			name: "missing",
			mutate: func(_ *testing.T, rows []experiment.Record) []experiment.Record {
				return slices.DeleteFunc(rows, func(row experiment.Record) bool {
					return row.Kind == "trial.ready"
				})
			},
			want: "measurement precedes readiness",
		},
		{
			name: "duplicate",
			mutate: func(t *testing.T, rows []experiment.Record) []experiment.Record {
				index := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Kind == "trial.ready"
				})
				require.NotEqual(t, -1, index)
				rows = slices.Insert(rows, index+1, rows[index])
				return rows
			},
			want: "duplicate generic resource trial readiness",
		},
		{
			name: "after measurement start",
			mutate: func(t *testing.T, rows []experiment.Record) []experiment.Record {
				ready := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Kind == "trial.ready"
				})
				start := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Kind == "trial.measurement.start"
				})
				require.NotEqual(t, -1, ready)
				require.NotEqual(t, -1, start)
				rows[ready], rows[start] = rows[start], rows[ready]
				return rows
			},
			want: "measurement precedes readiness",
		},
		{
			name: "wrong source",
			mutate: func(t *testing.T, rows []experiment.Record) []experiment.Record {
				index := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Kind == "trial.ready"
				})
				require.NotEqual(t, -1, index)
				rows[index].Source = "node"
				return rows
			},
			want: "invalid or reordered resource trial readiness",
		},
		{
			name: "wrong session",
			mutate: func(t *testing.T, rows []experiment.Record) []experiment.Record {
				index := slices.IndexFunc(rows, func(row experiment.Record) bool {
					return row.Kind == "trial.ready"
				})
				require.NotEqual(t, -1, index)
				rows[index].Session = 1
				return rows
			},
			want: "invalid or reordered resource trial readiness",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			result, err := ReadResourceRecording(
				resourceRecordingFixture(
					t,
					false,
					func(rows []experiment.Record) []experiment.Record {
						return test.mutate(t, rows)
					},
				),
			)
			require.ErrorContains(t, err, test.want)
			require.Nil(t, result)
		})
	}
}

func TestResourceRecordingRejectsMissingQualityAndPopulationEvidence(
	t *testing.T,
) {
	t.Parallel()
	for _, failure := range []string{"missing window offset", "missing counter", "missing sampler anchor", "missing sample", "wrong generation", "wrong PID", "unknown source", "failed read", "missing stderr", "required UTC", "missing process", "missing declaration", "native finalization"} {
		t.Run(failure, func(t *testing.T) {
			edit := func(rows []experiment.Record) []experiment.Record {
				var result []experiment.Record
				for _, row := range rows {
					if failure == "missing sampler anchor" &&
						row.Kind == "resource.sampler.start" ||
						failure == "missing stderr" &&
							row.Source == "node.stderr" ||
						failure == "missing process" &&
							row.Kind == "process.start" ||
						failure == "missing declaration" &&
							row.Kind == "trial.preparation" {
						continue
					}
					if row.Kind == "trial.ready" {
						result = append(result, row)
						continue
					}
					var fields map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(row.Data, &fields))
					if row.Kind == "resource.sample" {
						fields["cpu_seconds"] = json.RawMessage(`0`)
						if failure == "missing counter" {
							delete(fields, "cpu_seconds")
						}
						if failure == "missing sample" &&
							bytes.Equal(
								fields["counter_start_ns"],
								[]byte("1000000000"),
							) {
							continue
						}
						if failure == "wrong generation" {
							row.Session++
						}
						if failure == "wrong PID" {
							var id experiment.ProcessIdentity
							require.NoError(
								t,
								json.Unmarshal(fields["identity"], &id),
							)
							id.PID++
							fields["identity"], _ = json.Marshal(id)
						}
						if failure == "unknown source" {
							row.Source = "collector"
						}
						if failure == "failed read" {
							fields["error"] = json.RawMessage(`"read failed"`)
						}
					}
					if row.Kind == "trial.measurement.start" &&
						failure == "missing window offset" {
						fields["scheduled"] = json.RawMessage(
							`"2026-01-01T00:00:00Z"`,
						)
						fields["occurred_elapsed_ns"] = json.RawMessage(`1`)
						delete(fields, "scheduled_elapsed_ns")
					}
					if row.Kind == "trial.measurement.end" &&
						failure == "missing window offset" {
						fields["scheduled"] = json.RawMessage(
							`"2026-01-01T00:00:03Z"`,
						)
						fields["scheduled_elapsed_ns"] = json.RawMessage(
							`3000000000`,
						)
						fields["occurred_elapsed_ns"] = json.RawMessage(
							`3000000001`,
						)
					}
					if row.Kind == "trial.preparation" &&
						failure == "required UTC" {
						fields["require_utc"] = json.RawMessage(`true`)
						fields["clock_uncertainty_ns"] = json.RawMessage(`1000`)
					}
					if row.Kind == "trial.preparation" &&
						failure == "native finalization" {
						var p resourcePlan
						require.NoError(t, json.Unmarshal(row.Data, &p))
						p.Nodes[0].RequireNative = true
						p.Nodes[0].Endpoint.IsDingo = true
						p.Nodes[0].Endpoint.IsReference = false
						fields["nodes"], _ = json.Marshal(p.Nodes)
					}
					var err error
					row.Data, err = json.Marshal(fields)
					require.NoError(t, err)
					result = append(result, row)
				}
				return result
			}
			result, err := ReadResourceRecording(
				resourceRecordingFixture(t, false, edit),
			)
			require.Error(t, err)
			require.Nil(
				t,
				result,
				"partial resource results must not escape failed source validation",
			)
		})
	}
}

func TestResourceRecordingCannotCountOneDaemonAsTwoNodes(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record {
			var result []experiment.Record
			for _, row := range rows {
				if row.Kind == "trial.preparation" {
					var plan resourcePlan
					require.NoError(t, json.Unmarshal(row.Data, &plan))
					node := plan.Nodes[0]
					node.Process.Name, node.Mode, node.PID = "other", "attach", 10
					plan.Nodes = append(plan.Nodes, node)
					row.Data, _ = json.Marshal(plan)
				}
				result = append(result, row)
				if row.Source == "node" &&
					(row.Kind == "process.start" || row.Kind == "resource.sampler.start" || row.Kind == "resource.sample" || row.Kind == "resource.sampler.final") {
					copy := row
					copy.Source = "other"
					if row.Kind == "process.start" {
						copy.Kind = "process.attach"
						var data struct {
							Identity experiment.ProcessIdentity `json:"identity"`
							Spec     experiment.ProcessSpec     `json:"spec"`
						}
						require.NoError(t, json.Unmarshal(row.Data, &data))
						data.Spec.Name = "other"
						copy.Data, _ = json.Marshal(data)
					}
					result = append(result, copy)
				}
			}
			return result
		},
	)
	result, err := ReadResourceRecording(directory)
	require.ErrorContains(t, err, "multiple declared nodes")
	require.Nil(t, result)
}

func TestRecordedReferenceWiringUsesTheAttestedDaemon(t *testing.T) {
	t.Parallel()
	raw := referenceFixture(
		t,
		"Resources",
		`{"CentiCpu":7912,"Threads":9,"RSS":9599819776,"Live":5630880536}`,
	)
	directory := resourceRecordingFixture(t, false, nil, raw)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, result.Nodes[0].Reference, 1)
	observation := result.Nodes[0].Reference[0]
	require.Equal(t, "node", observation.Source)
	require.EqualValues(t, 1, observation.Generation)
	require.Equal(t, "Resources", observation.Namespace)
	require.JSONEq(t, `7912`, string(observation.Fields["CentiCpu"]))
	require.Nil(t, result.Nodes[0].Forge)
}

func TestWriteResourceRecordingVerifiesBeforeCreatingAndRefusesReplacement(
	t *testing.T,
) {
	t.Parallel()
	directory := resourceRecordingFixture(t, false, nil)
	require.NoError(t, WriteResourceRecording(directory))
	raw, err := os.ReadFile(filepath.Join(directory, "resources.json"))
	require.NoError(t, err)
	var result ResourceRecording
	require.NoError(t, json.Unmarshal(raw, &result))
	require.Len(t, result.Nodes, 1)
	require.Len(t, result.Nodes[0].Intervals, 4)
	require.Error(t, WriteResourceRecording(directory))
	after, err := os.ReadFile(filepath.Join(directory, "resources.json"))
	require.NoError(t, err)
	require.Equal(t, raw, after)
	bad := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record {
			for i, row := range rows {
				if row.Kind == "resource.sample" {
					return append(rows[:i], rows[i+1:]...)
				}
			}
			return rows
		},
	)
	require.Error(t, WriteResourceRecording(bad))
	_, err = os.Stat(filepath.Join(bad, "resources.json"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestResourceRecordingRequiresFinalPopulationAndWholeWindow(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"missing final", "wrong count", "failed final", "stopped early", "truncated window", "sample after final"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := resourceRecordingFixture(
				t,
				false,
				func(rows []experiment.Record) []experiment.Record {
					for i, row := range rows {
						if row.Kind != "resource.sampler.final" {
							continue
						}
						switch name {
						case "missing final":
							return append(rows[:i], rows[i+1:]...)
						case "sample after final":
							rows = append(rows, rows[i-1])
						case "truncated window":
							var plan resourcePlan
							require.NoError(
								t,
								json.Unmarshal(rows[0].Data, &plan),
							)
							plan.MeasurementNS = 6_000_000_000
							var err error
							rows[0].Data, err = json.Marshal(plan)
							require.NoError(t, err)
							for j, b := range rows {
								if b.Kind != "trial.measurement.start" &&
									b.Kind != "trial.measurement.end" {
									continue
								}
								var boundary experiment.MeasurementBoundary
								require.NoError(
									t,
									json.Unmarshal(b.Data, &boundary),
								)
								boundary.DurationNS = plan.MeasurementNS
								if b.Kind == "trial.measurement.end" {
									boundary.ScheduledNS += 3_000_000_000
									boundary.OccurredNS += 3_000_000_000
									boundary.Scheduled = boundary.Scheduled.Add(
										3 * time.Second,
									)
								}
								rows[j].Data, err = json.Marshal(boundary)
								require.NoError(t, err)
							}
						default:
							var final map[string]any
							require.NoError(t, json.Unmarshal(row.Data, &final))
							switch name {
							case "wrong count":
								final["samples"] = 4
							case "failed final":
								final["complete"] = false
							case "stopped early":
								final["controller_elapsed_ns"] = 1
							}
							var err error
							rows[i].Data, err = json.Marshal(final)
							require.NoError(t, err)
						}
						break
					}
					return rows
				},
			)
			_, err := ReadResourceRecording(directory)
			require.Error(t, err)
			if name == "truncated window" {
				require.ErrorContains(t, err, "bracket the complete")
			}
		})
	}
}

func TestRecordedUTCWindowUsesMeasuredBoundsWithoutUpgradingUnqualifiedTrials(
	t *testing.T,
) {
	t.Parallel()
	for _, required := range []bool{true, false} {
		directory := resourceRecordingFixture(
			t,
			true,
			func(rows []experiment.Record) []experiment.Record {
				var plan resourcePlan
				require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
				plan.RequireUTC, plan.ClockUncertaintyNS = required, 1000
				var err error
				rows[0].Data, err = json.Marshal(plan)
				require.NoError(t, err)
				for i := range rows {
					if rows[i].Kind == "resource.sample" {
						var sample experiment.ResourceSample
						require.NoError(
							t,
							json.Unmarshal(rows[i].Data, &sample),
						)
						sample.Clock.Synchronized, sample.Clock.UncertaintyNS = true, 17
						rows[i].Data, err = json.Marshal(sample)
						require.NoError(t, err)
					}
				}
				return rows
			},
		)
		result, err := ReadResourceRecording(directory)
		require.NoError(t, err)
		require.Equal(
			t,
			UTCBound{Synchronized: required, UncertaintyNS: 17},
			result.UTCWindow.Clock,
		)
		require.Equal(
			t,
			int64(3_000_000_000),
			result.UTCWindow.End.Sub(result.UTCWindow.Start).Nanoseconds(),
		)
	}
}

func TestRecordedUTCWindowRejectsInconsistentBoundaryAndZeroMeasuredBound(
	t *testing.T,
) {
	t.Parallel()
	for _, target := range []string{"boundary", "zero bound"} {
		directory := resourceRecordingFixture(
			t,
			true,
			func(rows []experiment.Record) []experiment.Record {
				var plan resourcePlan
				require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
				plan.RequireUTC, plan.ClockUncertaintyNS = true, 1000
				var err error
				rows[0].Data, err = json.Marshal(plan)
				require.NoError(t, err)
				for i := range rows {
					if rows[i].Kind == "resource.sample" {
						var sample experiment.ResourceSample
						require.NoError(
							t,
							json.Unmarshal(rows[i].Data, &sample),
						)
						sample.Clock.Synchronized, sample.Clock.UncertaintyNS = true, 17
						if target == "zero bound" {
							sample.Clock.UncertaintyNS = 0
						}
						rows[i].Data, err = json.Marshal(sample)
						require.NoError(t, err)
					}
					if target == "boundary" &&
						rows[i].Kind == "trial.measurement.end" {
						var boundary experiment.MeasurementBoundary
						require.NoError(
							t,
							json.Unmarshal(rows[i].Data, &boundary),
						)
						boundary.Scheduled = boundary.Scheduled.Add(
							time.Nanosecond,
						)
						rows[i].Data, err = json.Marshal(boundary)
						require.NoError(t, err)
					}
				}
				return rows
			},
		)
		_, err := ReadResourceRecording(directory)
		require.Error(t, err, target)
	}
}

func TestRecordedReferenceForgeTimingFlowsFromRawSourceToQualifiedResult(
	t *testing.T,
) {
	t.Parallel()
	var raw bytes.Buffer
	for i, observation := range referenceForgeRows(t, "AdoptedBlock") {
		require.NoError(t, json.NewEncoder(&raw).Encode(map[string]any{
			"at": time.Date(2026, 1, 1, 0, 0, 1, i*100, time.UTC),
			"ns": observation.Namespace, "thread": observation.Thread, "data": observation.Fields,
		}))
	}
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record {
			var plan resourcePlan
			require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
			plan.RequireUTC, plan.ClockUncertaintyNS = true, 1000
			var err error
			rows[0].Data, err = json.Marshal(plan)
			require.NoError(t, err)
			for i := range rows {
				if rows[i].Kind == "resource.sample" {
					var sample experiment.ResourceSample
					require.NoError(t, json.Unmarshal(rows[i].Data, &sample))
					sample.Clock.Synchronized, sample.Clock.UncertaintyNS = true, 17
					rows[i].Data, err = json.Marshal(sample)
					require.NoError(t, err)
				}
			}
			return rows
		},
		raw.Bytes(),
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, result.Nodes[0].ReferenceForgeTimings, 9)
	for _, timing := range result.Nodes[0].ReferenceForgeTimings {
		require.Equal(t, "node", timing.Source)
		require.True(t, timing.Inside)
		require.True(t, timing.AttemptComplete)
		require.NotNil(t, timing.Duration)
		if timing.Edge.Name == "leadership_to_signed" {
			require.Equal(
				t,
				UTCDurationBounds{LowerNS: 266, UpperNS: 334, OrderKnown: true},
				*timing.Duration,
			)
		} else {
			require.Equal(t, UTCDurationBounds{LowerNS: 66, UpperNS: 134, OrderKnown: true}, *timing.Duration)
		}
	}
}
