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
	"encoding/hex"
	"encoding/json"
	"math/big"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func clusterPublicationFixture(
	t *testing.T,
) ([]NodeResources, map[string]uint64, FetchBodyGraph, UTCBound, UTCWindow) {
	t.Helper()
	base, bound, window, at := tardinessFixture(t)
	hash := hex.EncodeToString(bytes.Repeat([]byte{1}, 32))
	hashJSON, err := json.Marshal(hash)
	require.NoError(t, err)
	graph := FetchBodyGraph{}
	require.NoError(
		t,
		graph.Add(
			experiment.RecordedBodyHeader{
				Hash:   bytes.Repeat([]byte{1}, 32),
				Parent: make([]byte, 32),
				Slot:   43205,
				Number: 1,
				Era:    "Conway",
			},
		),
	)
	node := func(name string) NodeResources {
		clock := base.SlotClocks[0]
		clock.Source = name
		return NodeResources{
			Name:       name,
			Eligible:   true,
			SlotClocks: []RecordedSlotClock{clock},
			SelectedChain: &SelectedChainRecording{
				FinalCanonical: []ReferencePoint{{Hash: hash, Slot: 43205}},
			},
		}
	}
	dingo, reference, missing := node(
		"dingo",
	), node(
		"reference",
	), node(
		"missing",
	)
	dingo.NativeBlocks = &NativeBlockAnalysis{
		AppliedBatches: []NativeAppliedBatch{
			{
				Source:     "exporter",
				Generation: 7,
				Publication: &NativeLedgerView{
					Observation: experiment.NativeObservation{
						Source: "exporter",
					},
					SnapshotGeneration: 7,
				},
				Members: []NativeBlockStage{
					{
						Observation: experiment.NativeObservation{
							Name:     "block.applied",
							Source:   "exporter",
							Sequence: 2,
							EndUTC:   at.Add(50 * time.Millisecond),
							Attributes: map[string]json.RawMessage{
								"block.hash": hashJSON,
							},
						},
					},
				},
			},
		},
	}
	reference.ReferencePublications = []ReferencePublication{
		{
			Observation: ReferenceObservation{
				Source:     "reference",
				Generation: 3,
				Sequence:   5,
				UTC:        at.Add(80 * time.Millisecond),
			},
			Tip: ReferencePoint{Hash: hash, Slot: 43205},
			Members: []ReferenceSelectedHeader{
				{Point: ReferencePoint{Hash: hash, Slot: 43205}},
			},
		},
	}
	missing.SelectedChain = nil
	return []NodeResources{
			dingo,
			reference,
			missing,
			{Name: "collector", Eligible: false},
		}, map[string]uint64{
			"dingo":     3,
			"reference": 3,
			"missing":   3,
		}, graph, bound, window
}

func TestClusterPublicationsRetainFixedPopulationAndUpperWitnesses(
	t *testing.T,
) {
	t.Parallel()
	nodes, generations, graph, bound, window := clusterPublicationFixture(t)
	rows, err := ReduceClusterPublications(
		nodes,
		generations,
		graph,
		bound,
		window,
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	row := rows[0]
	require.NotNil(t, row.SlotOccurrence)
	require.Equal(t, "inside", row.SlotOccurrence.Location)
	require.Len(t, row.SlotCalendars, 3)
	require.Len(t, row.Evidence, 2)
	require.Len(t, row.Quantiles, len(ioAdoptionCentiles()))
	require.Equal(t, []string{"dingo", "reference"}, row.CanonicalNodes)
	require.Equal(t, []string{"missing"}, row.CanonicalUnknownNodes)
	require.Empty(t, row.NonCanonicalNodes)
	require.EqualValues(t, 50000010, *row.Evidence[0].UpperNS)
	require.EqualValues(t, 80000010, *row.Evidence[1].UpperNS)
	require.Equal(
		t,
		"native_applied_publication_trace",
		row.Evidence[0].Boundary,
	)
	require.Equal(
		t,
		"reference_selected_suffix_publication_trace",
		row.Evidence[1].Boundary,
	)
	require.Equal(
		t,
		[]string{"dingo", "missing", "reference"},
		row.Quantiles[0].Population,
	)
	require.EqualValues(t, 2, row.Quantiles[0].Required)
	require.EqualValues(t, 80000010, *row.Quantiles[0].UpperNS)
	require.Nil(t, row.Quantiles[0].LowerNS)
	require.EqualValues(t, 2, row.Quantiles[0].States["left_censored"])
	require.EqualValues(t, 1, row.Quantiles[0].States["unknown"])
	require.EqualValues(t, 3, row.Quantiles[2].Required)
	require.Nil(t, row.Quantiles[2].UpperNS)
	require.Zero(t, row.Quantiles[2].States["right_censored"])
	raw, err := json.Marshal(rows)
	require.NoError(t, err)
	var decoded []ClusterPublicationPropagation
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, rows, decoded)
	rows[0].Header.Hash[0] = 8
	rows[0].Evidence[0].Calendars[0].Point.Hash[0] = 9
	require.Equal(t, byte(1), graph.headers[row.Hash].Hash[0])
	require.Equal(t, byte(1), nodes[0].SlotClocks[0].Point.Hash[0])
}

func TestClusterPublicationsKeepReapplicationsAndNegativeUpperBounds(
	t *testing.T,
) {
	t.Parallel()
	nodes, generations, graph, bound, window := clusterPublicationFixture(t)
	original := nodes[0].NativeBlocks.AppliedBatches[0]
	repeated := original
	repeated.Generation = 8
	view := *original.Publication
	view.SnapshotGeneration = 8
	repeated.Publication = &view
	repeated.Members = append([]NativeBlockStage(nil), original.Members...)
	repeated.Members[0].Observation.Sequence = 9
	repeated.Members[0].Observation.EndUTC = original.Members[0].Observation.EndUTC.Add(
		-time.Second,
	)
	nodes[0].NativeBlocks.AppliedBatches = append(
		nodes[0].NativeBlocks.AppliedBatches,
		repeated,
	)
	nodes[0].SelectedChain = nil
	rows, err := ReduceClusterPublications(
		nodes,
		generations,
		graph,
		bound,
		window,
	)
	require.NoError(t, err)
	require.Len(t, rows[0].Evidence, 3)
	require.Equal(t, []string{"reference"}, rows[0].CanonicalNodes)
	require.EqualValues(t, -949999990, *rows[0].Evidence[1].UpperNS)
	require.EqualValues(t, -949999990, *rows[0].Quantiles[0].Members[0].UpperNS)
}

func TestClusterPublicationsPreserveUnknownCandidatesAndForkCalendars(
	t *testing.T,
) {
	t.Parallel()
	nodes, generations, graph, bound, window := clusterPublicationFixture(t)
	loser := hex.EncodeToString(bytes.Repeat([]byte{2}, 32))
	nodes[0].NativeBlocks.Blocks = []NativeBlockLifecycle{{Hash: loser}}
	referenceLoser := hex.EncodeToString(bytes.Repeat([]byte{3}, 32))
	nodes[1].ReferenceForge = &ReferenceForgeAnalysis{
		Attempts: []ReferenceForgeAttempt{
			{Candidate: &ReferenceForgeCandidate{Hash: referenceLoser}},
		},
	}
	rows, err := ReduceClusterPublications(
		nodes,
		generations,
		graph,
		bound,
		window,
	)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	for _, row := range rows[1:] {
		require.Nil(t, row.Header)
		require.Empty(t, row.Evidence)
		require.EqualValues(t, 3, row.Quantiles[0].States["unknown"])
		require.Nil(t, row.Quantiles[0].UpperNS)
	}
	nodes[0].SlotClocks[0].Point.Hash = bytes.Repeat([]byte{4}, 32)
	rows, err = ReduceClusterPublications(
		nodes,
		generations,
		graph,
		bound,
		window,
	)
	require.NoError(t, err)
	require.Nil(t, rows[0].Evidence[0].UpperNS)
	require.NotEmpty(t, rows[0].Evidence[0].Unavailable)
	require.EqualValues(t, 2, rows[0].Quantiles[0].States["unknown"])
}

func TestClusterPublicationsRetainUnqualifiedAndMissingBodiesWithoutFiniteZeros(
	t *testing.T,
) {
	t.Parallel()
	for _, mutate := range []func(*[]NodeResources, *FetchBodyGraph, *UTCBound){
		func(_ *[]NodeResources, _ *FetchBodyGraph, b *UTCBound) { b.Synchronized = false },
		func(_ *[]NodeResources, g *FetchBodyGraph, _ *UTCBound) { g.headers = nil },
		func(n *[]NodeResources, _ *FetchBodyGraph, _ *UTCBound) {
			(*n)[0].SlotClocks = nil
			(*n)[1].SlotClocks = nil
		},
	} {
		nodes, generations, graph, bound, window := clusterPublicationFixture(t)
		mutate(&nodes, &graph, &bound)
		rows, err := ReduceClusterPublications(
			nodes,
			generations,
			graph,
			bound,
			window,
		)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Len(t, rows[0].Evidence, 2)
		for _, e := range rows[0].Evidence {
			require.Nil(t, e.UpperNS)
			require.NotEmpty(t, e.Unavailable)
		}
		require.EqualValues(t, 3, rows[0].Quantiles[0].States["unknown"])
		require.Nil(t, rows[0].Quantiles[0].UpperNS)
	}
}

func TestClusterPublicationsRejectContradictoryIdentitiesAndNativeStages(
	t *testing.T,
) {
	t.Parallel()
	for _, mutate := range []func(*[]NodeResources, map[string]uint64){
		func(n *[]NodeResources, _ map[string]uint64) { *n = append(*n, (*n)[0]) },
		func(_ *[]NodeResources, g map[string]uint64) { g["missing"] = 0 },
		func(n *[]NodeResources, _ map[string]uint64) {
			(*n)[0].NativeBlocks.AppliedBatches[0].Publication = nil
		},
		func(n *[]NodeResources, _ map[string]uint64) {
			(*n)[0].NativeBlocks.AppliedBatches[0].Members[0].Observation.Name = "block.selected"
		},
		func(n *[]NodeResources, _ map[string]uint64) {
			(*n)[0].NativeBlocks.AppliedBatches[0].Members[0].Observation.Source = "foreign"
		},
		func(n *[]NodeResources, _ map[string]uint64) {
			(*n)[1].ReferencePublications[0].Observation.Generation = 4
		},
		func(n *[]NodeResources, _ map[string]uint64) { (*n)[0].SlotClocks[0].Generation = 4 },
		func(n *[]NodeResources, _ map[string]uint64) {
			(*n)[1].ReferencePublications = append((*n)[1].ReferencePublications, (*n)[1].ReferencePublications[0])
		},
	} {
		nodes, generations, graph, bound, window := clusterPublicationFixture(t)
		mutate(&nodes, generations)
		_, err := ReduceClusterPublications(
			nodes,
			generations,
			graph,
			bound,
			window,
		)
		require.Error(t, err)
	}
}

func TestClusterPublicationSlotWindowUsesCalendarAndControllerBound(
	t *testing.T,
) {
	t.Parallel()
	nodes, generations, graph, bound, window := clusterPublicationFixture(t)
	at := nodes[0].NativeBlocks.AppliedBatches[0].Members[0].Observation.EndUTC.Add(
		-50 * time.Millisecond,
	)
	window.Start = at
	rows, err := ReduceClusterPublications(
		nodes,
		generations,
		graph,
		bound,
		window,
	)
	require.NoError(t, err)
	require.Equal(t, "boundary", rows[0].SlotOccurrence.Location)
	require.Equal(t, at, rows[0].SlotOccurrence.Earliest)
	require.Equal(t, at.Add(time.Nanosecond), rows[0].SlotOccurrence.Latest)
	window.Start = at.Add(time.Nanosecond * 20)
	rows, err = ReduceClusterPublications(
		nodes,
		generations,
		graph,
		bound,
		window,
	)
	require.NoError(t, err)
	require.Equal(t, "before", rows[0].SlotOccurrence.Location)
	window.Clock.Synchronized = false
	rows, err = ReduceClusterPublications(
		nodes,
		generations,
		graph,
		bound,
		window,
	)
	require.NoError(t, err)
	require.Nil(t, rows[0].SlotOccurrence)
	require.NotEmpty(t, rows[0].SlotUnavailable)
}

func TestClusterPublicationsRejectCrossMemberCalendarContradiction(
	t *testing.T,
) {
	t.Parallel()
	nodes, generations, graph, bound, window := clusterPublicationFixture(t)
	value, ok := new(
		big.Int,
	).SetString(nodes[1].SlotClocks[0].Schedule.SystemStartPicoseconds, 10)
	require.True(t, ok)
	nodes[1].SlotClocks[0].Schedule.SystemStartPicoseconds = value.Add(value, big.NewInt(1000000000000)).
		String()
	_, err := ReduceClusterPublications(
		nodes,
		generations,
		graph,
		bound,
		window,
	)
	require.ErrorContains(t, err, "contradictory block-slot calendars")
}
