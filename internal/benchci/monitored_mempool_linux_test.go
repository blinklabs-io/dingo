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
	"encoding/json"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func monitoredPoolFixture() experiment.MempoolSample {
	return experiment.MempoolSample{
		Identity: experiment.ProcessIdentity{
			PID:         10,
			BootID:      "boot",
			StartTicks:  20,
			Attestation: "running-image",
		},
		Sequence: 1, Endpoint: "/fixture/node.socket", ScheduledNS: 10, ReadStartNS: 11,
		AcquireStartNS: 12, AcquireEndNS: 13, ReadEndNS: 15,
		SlotUnavailable: "LocalTxMonitor client API does not expose the acquired slot",
		CapacityBytes:   1000, SizeBytes: 204, Count: 1, Complete: true,
		Transactions: [][]byte{{0x84, 0xa0, 0xa0, 0xf5, 0xf6}},
	}
}

func TestMonitoredMempoolPreservesNativeAndCommonAccounting(t *testing.T) {
	t.Parallel()
	sample := monitoredPoolFixture()
	result, err := ReduceMonitoredMempool(sample, MeasurementWindow{StartNS: 10, EndNS: 20})
	require.NoError(t, err)
	require.Equal(t, uint64(5), result.CommonCBORBytes)
	require.Equal(t, uint32(204), result.Sample.SizeBytes)
	require.Equal(t, uint32(1000), result.Sample.CapacityBytes)
	require.Equal(t, "inside", result.Location)
	require.Equal(t, int64(1), result.LatenessNS)
	require.Nil(t, result.Sample.AcquiredSlot)
	require.Equal(
		t,
		"d36a2619a672494604e11bb447cbcf5231e9f2ba25c2169177edc941bd50ad6c",
		result.Transactions[0].ID,
	)
	require.Equal(t, uint64(5), result.Transactions[0].CBORBytes)
	sample.Count, sample.SizeBytes, sample.Transactions = 0, 0, [][]byte{}
	result, err = ReduceMonitoredMempool(sample, MeasurementWindow{StartNS: 10, EndNS: 20})
	require.NoError(t, err)
	require.Zero(t, result.CommonCBORBytes)
	require.Empty(t, result.Transactions)
}

func TestMonitoredMempoolAcquisitionBracketsRemainCensoredAtWindowEdges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		start, end int64
		want       string
	}{
		{14, 20, "before"},
		{13, 20, "boundary"},
		{12, 20, "inside"},
		{10, 13, "boundary"},
		{10, 12, "after"},
	} {
		result, err := ReduceMonitoredMempool(
			monitoredPoolFixture(),
			MeasurementWindow{StartNS: tc.start, EndNS: tc.end},
		)
		require.NoError(t, err)
		require.Equal(t, tc.want, result.Location)
	}
}

func TestMonitoredMempoolRejectsTornOrContradictorySnapshots(t *testing.T) {
	t.Parallel()
	edits := map[string]func(*experiment.MempoolSample){
		"incomplete":       func(s *experiment.MempoolSample) { s.Complete = false },
		"error":            func(s *experiment.MempoolSample) { s.Error = "interrupted" },
		"population":       func(s *experiment.MempoolSample) { s.Count++ },
		"unknown slot":     func(s *experiment.MempoolSample) { s.SlotUnavailable = "" },
		"conflicting slot": func(s *experiment.MempoolSample) { n := uint64(0); s.AcquiredSlot = &n },
		"unattested":       func(s *experiment.MempoolSample) { s.Identity.Attestation = "declared" },
		"order":            func(s *experiment.MempoolSample) { s.AcquireEndNS = 10 },
		"native clock":     func(s *experiment.MempoolSample) { s.ReadEndNS = 10 },
		"future schedule":  func(s *experiment.MempoolSample) { s.ScheduledNS = 12 },
		"CBOR":             func(s *experiment.MempoolSample) { s.Transactions[0] = []byte{0xff} },
		"CBOR tail":        func(s *experiment.MempoolSample) { s.Transactions[0] = append(s.Transactions[0], 0) },
		"duplicate": func(s *experiment.MempoolSample) {
			s.Transactions = append(s.Transactions, bytes.Clone(s.Transactions[0]))
			s.Count++
		},
	}
	for name, edit := range edits {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sample := monitoredPoolFixture()
			edit(&sample)
			_, err := ReduceMonitoredMempool(sample, MeasurementWindow{StartNS: 10, EndNS: 20})
			require.Error(t, err)
		})
	}
}

func monitoredRecordingRows(t *testing.T, rows []experiment.Record) []experiment.Record {
	t.Helper()
	var plan resourcePlan
	require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
	plan.Nodes[0].NtC = "/fixture/node.socket"
	plan.Nodes[0].MempoolSampling = &experiment.MempoolSampling{
		PeriodNS:      1_000_000_000,
		ReadTimeoutNS: 100_000_000,
	}
	var err error
	rows[0].Data, err = json.Marshal(plan)
	require.NoError(t, err)
	var declaration struct {
		Identity experiment.ProcessIdentity `json:"identity"`
	}
	require.NoError(t, json.Unmarshal(rows[1].Data, &declaration))
	add := func(kind string, data any) {
		raw, err := json.Marshal(data)
		require.NoError(t, err)
		rows = append(rows, experiment.Record{Source: "node", Session: 1, Kind: kind, Data: raw})
	}
	add(
		"mempool.sampler.start",
		map[string]any{
			"endpoint":              plan.Nodes[0].NtC,
			"plan":                  plan.Nodes[0].MempoolSampling,
			"controller_elapsed_ns": 1_000_000_000,
		},
	)
	sample := monitoredPoolFixture()
	sample.Identity = declaration.Identity
	sample.ScheduledNS = 1_000_000_000
	sample.ReadStartNS += sample.ScheduledNS
	sample.AcquireStartNS += sample.ScheduledNS
	sample.AcquireEndNS += sample.ScheduledNS
	sample.ReadEndNS += sample.ScheduledNS
	add("mempool.sample", sample)
	add("mempool.sampler.final", map[string]any{"samples": 1, "complete": true})
	return rows
}

func TestRecordedMempoolUsesAttestedReceiptAndDeclaredSampler(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record { return monitoredRecordingRows(t, rows) },
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, result.Nodes[0].MempoolSamples, 1)
	require.Equal(t, uint64(5), result.Nodes[0].MempoolSamples[0].CommonCBORBytes)
	require.Equal(t, uint32(204), result.Nodes[0].MempoolSamples[0].Sample.SizeBytes)
}

func TestRecordedMempoolRejectsLossAndCrossGenerationSubstitution(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"mempool.sampler.start", "mempool.sample", "mempool.sampler.final", "identity", "order", "deadline", "endpoint", "missing native size", "missing transactions", "final count", "final error", "duplicate start", "duplicate final"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			directory := resourceRecordingFixture(
				t,
				false,
				func(rows []experiment.Record) []experiment.Record {
					rows = monitoredRecordingRows(t, rows)
					for i, row := range rows {
						if row.Kind == target {
							return append(rows[:i], rows[i+1:]...)
						}
						if row.Kind == "mempool.sample" {
							var data map[string]any
							require.NoError(t, json.Unmarshal(row.Data, &data))
							switch target {
							case "identity":
								data["identity"].(map[string]any)["pid"] = 11
							case "order":
								data["sequence"] = 2
							case "deadline":
								data["read_end_ns"] = 2_000_000_000
							case "endpoint":
								data["endpoint"] = "/other/socket"
							case "missing native size":
								delete(data, "native_size_bytes")
							case "missing transactions":
								delete(data, "transactions")
							}
							var err error
							rows[i].Data, err = json.Marshal(data)
							require.NoError(t, err)
						}
						if row.Kind == "mempool.sampler.final" {
							if target == "final count" {
								rows[i].Data = json.RawMessage(`{"samples":2,"complete":true}`)
							}
							if target == "final error" {
								rows[i].Data = json.RawMessage(
									`{"samples":1,"complete":true,"error":"lost"}`,
								)
							}
							if target == "duplicate final" {
								rows = append(rows, row)
							}
						}
						if row.Kind == "mempool.sampler.start" && target == "duplicate start" {
							rows = append(rows, row)
						}
					}
					return rows
				},
			)
			result, err := ReadResourceRecording(directory)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}
