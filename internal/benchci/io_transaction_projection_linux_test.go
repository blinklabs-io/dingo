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
	"encoding/json"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ioCPUFixture(sequence uint64, value string) *IOSampledCPUShare {
	return &IOSampledCPUShare{
		Source: "reference", Generation: 1, Sequence: sequence,
		LowerCores: &value, UpperCores: &value,
	}
}

func TestIOTransactionProjectionMatchesPinnedMachPerfEquations(t *testing.T) {
	t.Parallel()
	slots := []IOTransactionProjectionSlot{
		{
			ID:               "slot-1",
			Slot:             1,
			Collected:        10,
			Accepted:         7,
			AcceptedComplete: true,
			CPU:              ioCPUFixture(2, "1/2"),
		},
		{
			ID:               "slot-2",
			Slot:             2,
			Collected:        5,
			Accepted:         5,
			AcceptedComplete: true,
			CPU:              ioCPUFixture(3, "1/2"),
		},
		{
			ID:               "slot-3",
			Slot:             3,
			AcceptedComplete: true,
			CPU:              ioCPUFixture(4, "1/2"),
		},
	}
	result, err := SummarizeIOTransactionProjection(slots, uint64(time.Second))
	require.NoError(t, err)
	require.Equal(t, experiment.IOProfileSourceRevision, result.SourceRevision)
	require.EqualValues(t, 15, result.Collected)
	require.EqualValues(t, 12, result.Accepted)
	require.EqualValues(t, 3, *result.Rejected)
	require.Equal(
		t,
		IOProjectionRatio{Numerator: 3, Denominator: 15, Value: "1/5"},
		*result.RejectionRatio,
	)
	require.EqualValues(t, 3, result.SampledCPUPerCollected.SampleDenominator)
	require.Equal(t, "1/2", *result.SampledCPUPerCollected.MeanCoresLower)
	require.Equal(t, "3/2", *result.SampledCPUPerCollected.CPUSecondsLower)
	require.Equal(t, "100", *result.SampledCPUPerCollected.MillisecondsLower)
	require.Equal(
		t,
		result.SampledCPUPerCollected.MillisecondsLower,
		result.SampledCPUPerCollected.MillisecondsUpper,
	)
}

func TestIOTransactionProjectionMatchesPinnedMissingResourceSamples(
	t *testing.T,
) {
	t.Parallel()
	slots := make([]IOTransactionProjectionSlot, 15)
	for i := range slots {
		slot := uint64(i)
		slots[i] = IOTransactionProjectionSlot{
			ID: "slot-" + fmtUint(slot), Slot: slot,
			AcceptedComplete: true,
		}
		if i != 3 && i != 11 {
			slots[i].CPU = ioCPUFixture(slot+1, "1/2")
		}
	}
	slots[2].Collected = 10
	slots[2].Accepted = 7
	slots[6].Collected = 5
	slots[6].Accepted = 5

	result, err := SummarizeIOTransactionProjection(
		slots,
		uint64(time.Second),
	)
	require.NoError(t, err)
	require.Equal(t, uint64(13), result.SampledCPUPerCollected.SampleDenominator)
	require.Equal(t, uint64(2), result.SampledCPUPerCollected.MissingSamples)
	require.Equal(
		t,
		uint64(15_000_000_000),
		result.SampledCPUPerCollected.AnalysedNanoseconds,
	)
	require.Equal(t, "1/2", *result.SampledCPUPerCollected.MeanCoresLower)
	require.Equal(t, "15/2", *result.SampledCPUPerCollected.CPUSecondsLower)
	require.Equal(t, "500", *result.SampledCPUPerCollected.MillisecondsLower)
	require.Empty(t, result.SampledCPUPerCollected.Unavailable)
}

func TestIOTransactionProjectionUsesQualifiedSamplesAndKeepsZeroUnavailable(
	t *testing.T,
) {
	t.Parallel()
	missing := []IOTransactionProjectionSlot{
		{
			ID:               "slot-1",
			Slot:             1,
			Collected:        1,
			AcceptedComplete: true,
			CPU:              ioCPUFixture(2, "1/2"),
		},
		{
			ID:               "slot-2",
			Slot:             2,
			AcceptedComplete: true,
			CPUUnavailable:   "resource observation missing",
		},
	}
	result, err := SummarizeIOTransactionProjection(
		missing,
		uint64(time.Second),
	)
	require.NoError(t, err)
	require.Equal(t, uint64(1), result.SampledCPUPerCollected.MissingSamples)
	require.Equal(t, uint64(1), result.SampledCPUPerCollected.SampleDenominator)
	require.Equal(t, "1000", *result.SampledCPUPerCollected.MillisecondsLower)
	require.Empty(t, result.SampledCPUPerCollected.Unavailable)

	noSamples := []IOTransactionProjectionSlot{{
		ID: "slot-1", Slot: 1, Collected: 1, AcceptedComplete: true,
	}}
	result, err = SummarizeIOTransactionProjection(
		noSamples,
		uint64(time.Second),
	)
	require.NoError(t, err)
	require.Nil(t, result.SampledCPUPerCollected.MillisecondsLower)
	require.Contains(t, result.SampledCPUPerCollected.Unavailable, "qualified")

	zero := []IOTransactionProjectionSlot{{
		ID: "slot-1", Slot: 1, AcceptedComplete: true, CPU: ioCPUFixture(2, "1/2"),
	}}
	result, err = SummarizeIOTransactionProjection(zero, uint64(time.Second))
	require.NoError(t, err)
	require.NotNil(t, result.Rejected)
	require.Zero(t, *result.Rejected)
	require.Nil(t, result.RejectionRatio)
	require.Contains(t, result.RejectionUnavailable, "zero")
	require.Nil(t, result.SampledCPUPerCollected.MillisecondsLower)
	require.Contains(t, result.SampledCPUPerCollected.Unavailable, "zero")
}

func TestIOTransactionProjectionClampsRejectedAndRetainsTimingBounds(
	t *testing.T,
) {
	t.Parallel()
	lower, upper := "2/5", "3/5"
	result, err := SummarizeIOTransactionProjection(
		[]IOTransactionProjectionSlot{{
			ID: "slot-1", Slot: 1, Collected: 3, Accepted: 5,
			AcceptedComplete: true,
			CPU: &IOSampledCPUShare{
				Source: "reference", Generation: 1, Sequence: 2,
				LowerCores: &lower, UpperCores: &upper,
			},
		}},
		uint64(time.Second),
	)
	require.NoError(t, err)
	require.Zero(t, *result.Rejected)
	require.Equal(t, "0", result.RejectionRatio.Value)
	require.Equal(t, "400/3", *result.SampledCPUPerCollected.MillisecondsLower)
	require.Equal(t, "200", *result.SampledCPUPerCollected.MillisecondsUpper)

	result, err = SummarizeIOTransactionProjection(
		[]IOTransactionProjectionSlot{{
			ID: "slot-1", Slot: 1, Collected: 3, Accepted: 1,
			AcceptedComplete: false, CPU: ioCPUFixture(2, "1/2"),
		}},
		uint64(time.Second),
	)
	require.NoError(t, err)
	require.Nil(t, result.Rejected)
	require.Contains(t, result.RejectionUnavailable, "incomplete")
}

func ioProjectionSchedule(base time.Time) SlotClockSchedule {
	return SlotClockSchedule{
		SystemStartPicoseconds: new(big.Int).Mul(
			big.NewInt(base.UnixNano()),
			big.NewInt(1000),
		).String(),
		Eras: []EraSlotClock{{
			Index: 0, BeginSlot: 0, BeginEpoch: 0, BeginPicoseconds: "0",
			EpochLength: 100, SlotLengthMS: 1000,
		}},
	}
}

func ioProjectionHostClock(
	t *testing.T,
	base time.Time,
) (HostClockModel, HostWindow) {
	t.Helper()
	model, err := ReduceHostClockPairs(
		"boot",
		"time:[1]",
		[]experiment.HostClockPair{
			{
				BeforeNS: int64(time.Second),
				AfterNS:  int64(time.Second),
				WallUTC:  base.Add(-time.Second),
			},
			{
				BeforeNS: int64(10 * time.Second),
				AfterNS:  int64(10 * time.Second),
				WallUTC:  base.Add(8 * time.Second),
			},
		},
	)
	require.NoError(t, err)
	window, err := model.Window(base, base.Add(4*time.Second))
	require.NoError(t, err)
	return *model, window
}

func TestReferenceIOTransactionProjectionUsesCollectedAndSampledCPUSources(
	t *testing.T,
) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := referenceBufferedAdmissionRows(t)
	for i := range rows {
		if i < 2 {
			rows[i].UTC = base.Add(
				time.Second + time.Duration(i)*100*time.Millisecond,
			)
		} else {
			rows[i].UTC = base.Add(2*time.Second + time.Duration(i-2)*100*time.Millisecond)
		}
	}
	reference, err := ReduceReferenceAdmissionsV1(rows)
	require.NoError(t, err)
	runtime := make([]ReferenceRuntimeDiagnostics, 4)
	for i := range runtime {
		counter := uint64(i * 50)
		runtime[i].Observation = ReferenceObservation{
			Source: "reference", Generation: 1, Sequence: uint64(i + 10),
			UTC: base.Add(500*time.Millisecond + time.Duration(i)*time.Second),
			Fields: map[string]json.RawMessage{
				"CentiCpu": json.RawMessage(fmtUint(counter)),
			},
		}
	}
	filtered := IOSlotFilterResult{}
	for slot := uint64(1); slot <= 3; slot++ {
		filtered.Accepted = append(filtered.Accepted, IOSlotFilterDecision{
			Row:      IOSlotFilterRow{ID: "slot-" + fmtUint(slot), Slot: slot},
			Accepted: true,
		})
	}
	model, window := ioProjectionHostClock(t, base)
	result, err := ReduceReferenceIOTransactionProjection(
		reference,
		runtime,
		ioProjectionSchedule(base),
		filtered,
		model,
		window,
	)
	require.NoError(t, err)
	require.EqualValues(t, 4, result.Collected)
	require.EqualValues(t, 2, result.Accepted)
	require.EqualValues(t, 2, *result.Rejected)
	require.Equal(t, "1/2", result.RejectionRatio.Value)
	require.Equal(t, "375", *result.SampledCPUPerCollected.MillisecondsLower)
}

func TestPopulateIOTransactionProjectionUsesAttestedReferenceEvidence(
	t *testing.T,
) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := referenceBufferedAdmissionRows(t)
	for i := range rows {
		if i < 2 {
			rows[i].UTC = base.Add(
				time.Second + time.Duration(i)*100*time.Millisecond,
			)
		} else {
			rows[i].UTC = base.Add(
				2*time.Second + time.Duration(i-2)*100*time.Millisecond,
			)
		}
	}
	reference, err := ReduceReferenceAdmissionsV1(rows)
	require.NoError(t, err)
	runtime := make([]ReferenceRuntimeDiagnostics, 4)
	for i := range runtime {
		counter := uint64(i * 50)
		runtime[i].Observation = ReferenceObservation{
			Source: "reference", Generation: 1, Sequence: uint64(i + 10),
			UTC: base.Add(
				500*time.Millisecond + time.Duration(i)*time.Second,
			),
			Fields: map[string]json.RawMessage{
				"CentiCpu": json.RawMessage(fmtUint(counter)),
			},
		}
	}
	filtered := IOSlotFilterResult{}
	for slot := uint64(1); slot <= 3; slot++ {
		filtered.Accepted = append(filtered.Accepted, IOSlotFilterDecision{
			Row: IOSlotFilterRow{
				ID: "slot-" + fmtUint(slot), Slot: slot,
			},
			Accepted: true,
		})
	}
	model, window := ioProjectionHostClock(t, base)
	recording := ResourceRecording{
		IOChainFilters: &IOChainFilterAnalysis{Slots: filtered},
		HostClock:      &model,
		HostWindow:     &window,
		Nodes: []NodeResources{
			{
				Name: "reference", Eligible: true,
				Implementation: "reference",
				Identity: experiment.ProcessIdentity{
					BootID:        model.BootID,
					TimeNamespace: model.TimeNamespace,
				},
				ReferenceAdmissions: reference,
				ReferenceRuntime:    runtime,
				SlotClocks: []RecordedSlotClock{
					{
						Source: "reference", Generation: 1,
						Schedule: ioProjectionSchedule(base),
					},
				},
			},
			{
				Name: "dingo", Eligible: true,
				Implementation: "dingo",
			},
		},
	}
	require.NoError(t, populateIOTransactionProjections(&recording))
	projection := recording.Nodes[0].IOTransactionProjection
	require.NotNil(t, projection)
	require.Empty(t, recording.Nodes[0].IOProjectionUnavailable)
	require.EqualValues(t, 4, projection.Collected)
	require.EqualValues(t, 2, projection.Accepted)
	require.Nil(t, recording.Nodes[1].IOTransactionProjection)
}

func ioProfileResourceRecordingFixture(
	t *testing.T,
	native bool,
	mutate func(*resourcePlan),
) string {
	t.Helper()
	entry := experiment.IOProfileCatalog()[0]
	resolvedPath := filepath.Join(t.TempDir(), "resolved-profile.json")
	resolvedRaw, err := json.Marshal(map[string]any{
		"name": entry.Name, "scenario": "fixed-loaded",
		"cluster": nil,
		"composition": map[string]any{
			"locations": []string{"loopback"}, "n_bft_hosts": 0,
			"n_singular_hosts": 1, "n_dense_hosts": 0,
			"dense_pool_density": 1, "with_proxy": false,
			"with_explorer": false, "topology": "uni-circle",
			"n_hosts": 1, "n_pools": 1, "n_singular_pools": 1,
			"n_dense_pools": 0, "n_pool_hosts": 1,
		},
		"genesis": map[string]any{
			"slot_duration": 1, "epoch_length": 600,
			"active_slots_coeff": 0.05, "parameter_k": 3,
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
			"supply_delegated":      int64(1_000_000_000_000_000),
			"supply_total":          int64(1_010_000_000_000_000),
			"genesis_future_offset": 0, "generator_duration": 3,
			"shutdown_time": nil,
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(resolvedPath, resolvedRaw, 0o600))
	resolvedDigest, err := experiment.FileSHA256(resolvedPath)
	require.NoError(t, err)
	generatorPath := filepath.Join(filepath.Dir(resolvedPath), "generator.json")
	require.NoError(t, os.WriteFile(
		generatorPath,
		[]byte(`{"workload":"fixed-loaded"}`),
		0o600,
	))
	generatorDigest, err := experiment.FileSHA256(generatorPath)
	require.NoError(t, err)
	referencePath := filepath.Join(filepath.Dir(resolvedPath), "reference.json")
	referenceRaw := []byte(
		`{"TxSubmissionInitDelay":0,"TxSubmissionLogicVersion":"TxSubmissionLogicV1","UseTraceDispatcher":true,"TraceOptions":{"":{"detail":"DDetailed","severity":"Info","backends":["Stdout MachineFormat"]},"TxSubmission.TxInbound":{"severity":"Debug"}}}`,
	)
	require.NoError(t, os.WriteFile(referencePath, referenceRaw, 0o600))
	referenceDigest, err := experiment.FileSHA256(referencePath)
	require.NoError(t, err)
	var startup *int64
	if !native {
		zero := int64(0)
		startup = &zero
	}
	inputs := map[string]experiment.IOProfileInput{}
	for _, name := range []string{
		"resolved-profile", "genesis", "protocol-parameters", "topology",
		"dataset", "generator", "filters", "snapshot-policy",
		"node-configuration",
	} {
		inputs[name] = experiment.IOProfileInput{
			Disposition: "not-applicable",
			Reason:      "fixture has no " + name + " input",
		}
	}
	inputs["resolved-profile"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: resolvedPath, SHA256: resolvedDigest,
	}
	inputs["generator"] = experiment.IOProfileInput{
		Disposition: "artifact", Path: generatorPath, SHA256: generatorDigest,
	}
	topology := experiment.IOProfileTopology{
		Locations:        []string{"loopback"},
		Kind:             "uni-circle",
		Hosts:            1,
		PoolHosts:        1,
		SingularHosts:    1,
		DensePoolDensity: 1,
		Pools:            1,
		SingularPools:    1,
	}
	inputs["topology"] = writeIOProfileTopologyFixture(
		t,
		filepath.Dir(resolvedPath),
		topology,
	)
	profile := experiment.IOProfileResolution{
		SourceRevision:     experiment.IOProfileSourceRevision,
		Name:               entry.Name,
		Family:             entry.Family,
		Scenario:           "fixed-loaded",
		EnableP2P:          true,
		PopulationIdentity: entry.PopulationIdentity,
		MeasurementNS:      3_000_000_000,
		Genesis: experiment.IOProfileGenesis{
			SlotDurationNS: 1_000_000_000, EpochLength: 600,
			ActiveSlotsCoefficient: "1/20", SecurityParameter: 3,
			UTxOKeys: 1, PerPoolBalance: 1_000_000_000_000_000,
			DelegatedSupply: 1_000_000_000_000_000,
			FundsBalance:    10_000_000_000_000,
			TotalSupply:     1_010_000_000_000_000,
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
			TracingBackend:   "trace-dispatcher",
			RTSFlagsOverride: []string{},
		},
		Inputs:            inputs,
		ArtifactRevisions: map[string]string{"registry": "fixture"},
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"node": {
				TransactionSubmissionStartupNS: startup,
				StorageBackend:                 "fixture",
				RuntimeOptions:                 []string{},
				TracingMode:                    "fixture",
				SnapshotPolicy:                 experiment.IOProfileSnapshotsDisabled,
			},
		},
	}
	var declaredProcess experiment.ProcessSpec
	var streamOverride [][]byte
	if native {
		streamOverride = append(
			streamOverride,
			resourceNativeStreamFixture(t, false),
		)
	}
	directory := resourceRecordingFixture(
		t,
		native,
		func(rows []experiment.Record) []experiment.Record {
			for i := range rows {
				switch rows[i].Kind {
				case "trial.preparation":
					var plan resourcePlan
					require.NoError(t, json.Unmarshal(rows[i].Data, &plan))
					plan.IOProfile = &profile
					plan.Generator = &experiment.GeneratorPlan{
						Process: experiment.ProcessSpec{
							Name: "generator", Generation: 1,
							Executable: "/fixture/generator",
							Directory:  filepath.Dir(generatorPath),
							StateDirectory: filepath.Join(
								filepath.Dir(generatorPath),
								"generator-state",
							),
							SHA256: strings.Repeat("b", 64),
							InputFiles: map[string]string{
								generatorPath: generatorDigest,
							},
						},
						DeclaredOffers: profile.Generator.TransactionCount,
					}
					plan.Nodes[0].Process.InputFiles = map[string]string{
						resolvedPath:            resolvedDigest,
						inputs["topology"].Path: inputs["topology"].SHA256,
					}
					if !native {
						plan.Nodes[0].Process.Arguments = []string{
							"run", "--config", referencePath,
						}
						plan.Nodes[0].Process.InputFiles[referencePath] =
							referenceDigest
						plan.Nodes[0].ReferenceTxConfiguration =
							&experiment.ReferenceTxConfiguration{
								Path: referencePath,
								JSON: referenceRaw,
							}
					}
					if mutate != nil {
						mutate(&plan)
					}
					declaredProcess = plan.Nodes[0].Process
					raw, err := json.Marshal(plan)
					require.NoError(t, err)
					rows[i].Data = raw
				case "process.start":
					var started struct {
						Identity experiment.ProcessIdentity `json:"identity"`
						Spec     experiment.ProcessSpec     `json:"spec"`
					}
					require.NoError(t, json.Unmarshal(rows[i].Data, &started))
					started.Spec = declaredProcess
					started.Identity.Arguments = append(
						[]string{declaredProcess.Executable},
						declaredProcess.Arguments...,
					)
					raw, err := json.Marshal(started)
					require.NoError(t, err)
					rows[i].Data = raw
				case "resource.sample":
					var sample experiment.ResourceSample
					require.NoError(t, json.Unmarshal(rows[i].Data, &sample))
					sample.Identity.Arguments = append(
						[]string{declaredProcess.Executable},
						declaredProcess.Arguments...,
					)
					raw, err := json.Marshal(sample)
					require.NoError(t, err)
					rows[i].Data = raw
				}
			}
			return rows
		},
		streamOverride...,
	)
	return directory
}

func TestResourceRecordingRetainsUnavailableIOProjection(t *testing.T) {
	t.Parallel()
	directory := ioProfileResourceRecordingFixture(t, false, nil)
	recording, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, recording.Nodes, 1)
	require.Nil(t, recording.Nodes[0].IOTransactionProjection)
	require.Contains(
		t,
		recording.Nodes[0].IOProjectionUnavailable,
		"IO chain filters are unavailable",
	)
	require.Nil(t, recording.Nodes[0].IOSlotCadence)
	require.Contains(
		t,
		recording.Nodes[0].IOSlotCadenceUnavailable,
		"IO chain filters are unavailable",
	)
}

func TestReadResourceRecordingBindsIOProfileStartupToProcess(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		native  bool
		mutate  func(*resourcePlan)
		wantErr string
	}{
		{name: "Dingo declaration not applicable", native: true},
		{name: "reference declaration zero", native: false},
		{
			name:   "Dingo zero declaration",
			native: true,
			mutate: func(plan *resourcePlan) {
				value := int64(0)
				settings := plan.IOProfile.NodeSettings["node"]
				settings.TransactionSubmissionStartupNS = &value
				plan.IOProfile.NodeSettings["node"] = settings
			},
			wantErr: "does not apply",
		},
		{
			name:   "Dingo nonzero declaration",
			native: true,
			mutate: func(plan *resourcePlan) {
				value := int64(1)
				settings := plan.IOProfile.NodeSettings["node"]
				settings.TransactionSubmissionStartupNS = &value
				plan.IOProfile.NodeSettings["node"] = settings
			},
			wantErr: "does not apply",
		},
		{
			name: "reference declaration missing",
			mutate: func(plan *resourcePlan) {
				settings := plan.IOProfile.NodeSettings["node"]
				settings.TransactionSubmissionStartupNS = nil
				plan.IOProfile.NodeSettings["node"] = settings
			},
			wantErr: "requires zero transaction-submission startup delay",
		},
		{
			name: "reference declaration nonzero",
			mutate: func(plan *resourcePlan) {
				value := int64(1)
				settings := plan.IOProfile.NodeSettings["node"]
				settings.TransactionSubmissionStartupNS = &value
				plan.IOProfile.NodeSettings["node"] = settings
			},
			wantErr: "requires zero transaction-submission startup delay",
		},
		{
			name: "reference configuration missing",
			mutate: func(plan *resourcePlan) {
				plan.Nodes[0].ReferenceTxConfiguration = nil
			},
			wantErr: "lacks its selected transaction configuration",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			directory := ioProfileResourceRecordingFixture(
				t,
				test.native,
				test.mutate,
			)
			_, err := ReadResourceRecording(directory)
			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestReferenceIOTransactionProjectionTreatsFirstResourceSampleAsBaseline(
	t *testing.T,
) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := referenceBufferedAdmissionRows(t)
	for i := range rows {
		rows[i].UTC = base.Add(time.Second)
	}
	reference, err := ReduceReferenceAdmissionsV1(rows)
	require.NoError(t, err)
	runtime := []ReferenceRuntimeDiagnostics{{Observation: ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: 1,
		UTC: base.Add(time.Second),
		Fields: map[string]json.RawMessage{
			"CentiCpu": json.RawMessage("50000"),
		},
	}}}
	model, window := ioProjectionHostClock(t, base)
	result, err := ReduceReferenceIOTransactionProjection(
		reference,
		runtime,
		ioProjectionSchedule(base),
		IOSlotFilterResult{Accepted: []IOSlotFilterDecision{{
			Row: IOSlotFilterRow{ID: "slot-1", Slot: 1}, Accepted: true,
		}}},
		model,
		window,
	)
	require.NoError(t, err)
	require.EqualValues(t, 1, result.SampledCPUPerCollected.MissingSamples)
	require.Contains(t, result.SampledCPUPerCollected.Unavailable, "qualified")
	require.Nil(t, result.SampledCPUPerCollected.MillisecondsLower)
}

func fmtUint(value uint64) string {
	return new(big.Int).SetUint64(value).String()
}

func TestIOTransactionProjectionRejectsOverflowAndReversedBounds(t *testing.T) {
	t.Parallel()
	_, err := SummarizeIOTransactionProjection(
		[]IOTransactionProjectionSlot{
			{
				ID:               "a",
				Collected:        math.MaxUint64,
				AcceptedComplete: true,
				CPUUnavailable:   "missing",
			},
			{
				ID:               "b",
				Collected:        1,
				AcceptedComplete: true,
				CPUUnavailable:   "missing",
			},
		},
		1,
	)
	require.ErrorContains(t, err, "overflows")
	lower, upper := "2", "1"
	_, err = SummarizeIOTransactionProjection(
		[]IOTransactionProjectionSlot{{
			ID: "a", Collected: 1, AcceptedComplete: true,
			CPU: &IOSampledCPUShare{
				Source: "reference", Generation: 1, Sequence: 1,
				LowerCores: &lower, UpperCores: &upper,
			},
		}},
		1,
	)
	require.ErrorContains(t, err, "reversed")
}

func TestSuiteIOProjectionEvidenceDoesNotReplaceTruthfulMetricFamilies(
	t *testing.T,
) {
	t.Parallel()
	projection, err := SummarizeIOTransactionProjection(
		[]IOTransactionProjectionSlot{{
			ID: "slot-1", Slot: 1, Collected: 2, Accepted: 1,
			AcceptedComplete: true, CPU: ioCPUFixture(2, "1/2"),
		}},
		uint64(time.Second),
	)
	require.NoError(t, err)
	trial := SuiteTrialEvidence{
		Distributions: map[string]uint64{},
		Families:      map[int]uint64{},
	}
	require.NoError(t, suiteIOProjectionEvidence(&trial, projection))
	require.EqualValues(
		t,
		1,
		trial.Distributions["io_collected_transaction_projection"],
	)
	require.EqualValues(
		t,
		1,
		trial.Distributions["io_rejected_transaction_projection"],
	)
	require.EqualValues(
		t,
		1,
		trial.Distributions["io_sampled_cpu_per_collected_projection"],
	)
	require.Zero(t, trial.Families[19])
	require.Zero(t, trial.Families[20])
	require.Zero(t, trial.Families[21])
	recorded, err := json.Marshal(NodeResources{
		Name:                    "reference",
		IOTransactionProjection: projection,
	})
	require.NoError(t, err)
	var decoded NodeResources
	require.NoError(t, json.Unmarshal(recorded, &decoded))
	require.Equal(t, projection, decoded.IOTransactionProjection)
}
