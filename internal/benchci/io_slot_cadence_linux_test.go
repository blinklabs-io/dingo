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
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ioCadenceAccepted(slots ...uint64) IOSlotFilterResult {
	result := IOSlotFilterResult{}
	for _, slot := range slots {
		result.Accepted = append(result.Accepted, IOSlotFilterDecision{
			Row: IOSlotFilterRow{
				ID: "slot-" + fmtUint(slot), Slot: slot,
			},
			Accepted: true,
		})
	}
	return result
}

func ioCadenceResource(
	sequence uint64,
	at time.Time,
	centiCPU uint64,
) ReferenceObservation {
	return ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: sequence,
		Namespace: "Resources", UTC: at,
		Fields: map[string]json.RawMessage{
			"CentiCpu": json.RawMessage(fmtUint(centiCPU)),
		},
	}
}

func ioCadenceMempool(
	sequence uint64,
	namespace string,
	count uint64,
) ReferenceObservation {
	raw, _ := json.Marshal(
		map[string]uint64{"numTxs": count, "bytes": count * 10},
	)
	return ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: sequence,
		Namespace: namespace,
		Fields: map[string]json.RawMessage{
			"mempoolSize": raw,
		},
	}
}

func TestIOSlotCadenceCarriesPinnedResourceAndMempoolState(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	resources := []ReferenceObservation{
		ioCadenceResource(1, base.Add(time.Second), 0),
		ioCadenceResource(3, base.Add(2*time.Second), 50),
		ioCadenceResource(6, base.Add(3*time.Second), 150),
	}
	node := NodeResources{
		Name: "reference", Implementation: "reference",
		Reference: []ReferenceObservation{
			resources[0],
			ioCadenceMempool(2, "Mempool.AddedTx", 3),
			resources[1],
			ioCadenceMempool(4, "Mempool.RemoveTxs", 1),
			{
				Source: "reference", Generation: 1, Sequence: 5,
				Namespace: "Mempool.RejectedTx",
			},
			resources[2],
		},
	}
	for _, observation := range resources {
		node.ReferenceRuntime = append(
			node.ReferenceRuntime,
			ReferenceRuntimeDiagnostics{Observation: observation},
		)
	}
	model, window := ioProjectionHostClock(t, base)
	result, err := ReduceIOSlotCadence(
		node,
		ioCadenceAccepted(2, 4),
		ioProjectionSchedule(base),
		&model,
		&window,
	)
	require.NoError(t, err)
	require.Equal(t, experiment.IOProfileSourceRevision, result.SourceRevision)
	require.Len(t, result.Slots, 2)
	require.NotNil(t, result.Slots[0].ResourceCPU)
	require.NotNil(t, result.Slots[1].ResourceCPU)
	require.Equal(t, "1/2", *result.Slots[0].ResourceCPU.LowerCores)
	require.Equal(t, "1", *result.Slots[1].ResourceCPU.LowerCores)
	require.EqualValues(t, 1, *result.Slots[0].MempoolTransactions)
	require.EqualValues(t, 1, *result.Slots[1].MempoolTransactions)
	require.EqualValues(t, 4, *result.Slots[1].MempoolSourceSequence)
	require.Contains(
		t,
		result.Slots[0].LedgerDensityUnavailable,
		"omits selected-fragment window endpoints",
	)
}

func TestIOSlotCadenceDoesNotAssignUnanchoredMempoolState(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: []ReferenceObservation{
				ioCadenceMempool(1, "Mempool.AddedTx", 3),
				ioCadenceResource(2, base.Add(2*time.Second), 0),
			},
		},
		ioCadenceAccepted(1, 2),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	for _, slot := range result.Slots {
		require.Nil(t, slot.MempoolTransactions)
		require.Contains(t, slot.MempoolUnavailable, "no AddedTx")
	}
}

func TestIOSlotCadenceRetainsSamePublicationDensityWindow(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	start := SnapshotPoint{
		Hash: strings.Repeat("a", 64), Slot: 10, Number: 2,
	}
	end := SnapshotPoint{
		Hash: strings.Repeat("b", 64), Slot: 30, Number: 5,
	}
	selected := NativeLedgerView{
		Observation: experiment.NativeObservation{
			Source: "dingo", Sequence: 7,
			EndUTC: base.Add(3 * time.Second),
		},
		NewTip: end, SnapshotGeneration: 9,
		Density: &NativeLedgerDensity{
			Value: 3.0 / 20.0, Source: "selected_fragment",
			RequestedWindowBlocks: 3, Start: start, End: end,
		},
	}
	unavailable := NativeLedgerView{
		Observation: experiment.NativeObservation{
			Source: "dingo", Sequence: 8,
			EndUTC: base.Add(5 * time.Second),
		},
		DensityUnavailable: "native selected-fragment diagnostics unavailable at this published position",
	}
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "dingo", Implementation: "dingo",
			LedgerViews: []NativeLedgerView{selected, unavailable},
		},
		ioCadenceAccepted(3, 4, 5),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	for _, slot := range result.Slots[:2] {
		require.NotNil(t, slot.SelectedFragmentDensity)
		require.Equal(t, start, slot.SelectedFragmentDensity.Start)
		require.Equal(t, end, slot.SelectedFragmentDensity.End)
		require.EqualValues(
			t,
			7,
			slot.SelectedFragmentDensity.PublicationSequence,
		)
		require.Empty(t, slot.LedgerDensityUnavailable)
	}
	require.Nil(t, result.Slots[2].SelectedFragmentDensity)
	require.Contains(t, result.Slots[2].LedgerDensityUnavailable, "unavailable")
	require.Contains(
		t,
		result.Slots[0].ResourceUnavailable,
		"native counter-interval",
	)
	require.Contains(
		t,
		result.Slots[0].MempoolUnavailable,
		"atomic acquisition",
	)
}

func TestIOSlotCadenceRejectsDensityFromAnotherPublishedPoint(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	node := NodeResources{
		Name: "dingo", Implementation: "dingo",
		LedgerViews: []NativeLedgerView{{
			Observation: experiment.NativeObservation{
				Source: "dingo", Sequence: 1,
				EndUTC: base.Add(time.Second),
			},
			NewTip: SnapshotPoint{
				Hash: strings.Repeat("a", 64), Slot: 1, Number: 1,
			},
			Density: &NativeLedgerDensity{
				Source: "selected_fragment", RequestedWindowBlocks: 1,
				Start: SnapshotPoint{
					Hash: strings.Repeat("a", 64), Slot: 1, Number: 1,
				},
				End: SnapshotPoint{
					Hash: strings.Repeat("b", 64), Slot: 2, Number: 2,
				},
			},
		}},
	}
	_, err := ReduceIOSlotCadence(
		node,
		ioCadenceAccepted(1),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.ErrorContains(t, err, "published fragment")
}
