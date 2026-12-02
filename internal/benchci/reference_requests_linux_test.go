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
	"maps"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func requestPairFixture(
	t *testing.T,
) (NodeResources, []NodeResources, FetchBodyGraph, *HostClockModel, *HostWindow) {
	t.Helper()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	hashes := [][]byte{
		bytes.Repeat([]byte{0xaa}, 32),
		bytes.Repeat([]byte{0xbb}, 32),
		bytes.Repeat([]byte{0xcc}, 32),
	}
	var graph FetchBodyGraph
	for i, slot := range []uint64{0, 40, 100} {
		parent := make([]byte, 32)
		if i > 0 {
			parent = hashes[i-1]
		}
		require.NoError(
			t,
			graph.Add(
				experiment.RecordedBodyHeader{
					Hash:   hashes[i],
					Parent: parent,
					Slot:   slot,
					Number: []uint64{10, 10, 11}[i],
					Era:    "Byron",
				},
			),
		)
	}
	fields := map[string]json.RawMessage{
		"head":   json.RawMessage(`"` + hex.EncodeToString(hashes[2]) + `"`),
		"length": json.RawMessage(`2`),
		"peer": json.RawMessage(
			`{"connectionId":"127.0.0.1:5102 127.0.0.1:5101"}`,
		),
	}
	identity := experiment.ProcessIdentity{
		PID:              10,
		BootID:           "boot",
		TimeNamespace:    "time:[1]",
		NetworkNamespace: "net:[1]",
	}
	reference := NodeResources{
		Name:           "reference",
		Implementation: "reference",
		Identity:       identity,
		Reference: []ReferenceObservation{
			{
				Source:     "reference",
				Generation: 1,
				Sequence:   1,
				Thread:     "68",
				UTC:        base.Add(time.Millisecond),
				Namespace:  "BlockFetch.Client.SendFetchRequest",
				Fields:     fields,
			},
		},
	}
	attrs := map[string]json.RawMessage{}
	for k, v := range map[string]any{
		"peer.connection_id": "127.0.0.1:5101<->127.0.0.1:5102", "protocol.session": "5", "range.id": "0000000000000001",
		"range.start.slot": "0", "range.start.hash": hex.EncodeToString(hashes[0]), "range.end.slot": "100", "range.end.hash": hex.EncodeToString(hashes[2]), "range.blocks_sent": "3", "range.outcome": "complete",
		"range.reached_end": true, "range.batch_done": true,
	} {
		attrs[k], _ = json.Marshal(v)
	}
	native := NodeResources{
		Name:           "dingo",
		Implementation: "dingo",
		Identity:       identity,
		ServedRanges: []experiment.NativeObservation{
			{
				Name:       "blockfetch.range.served",
				Source:     "native-source",
				Sequence:   1,
				StartUTC:   base.Add(2 * time.Millisecond),
				Context:    json.RawMessage(`{"SpanID":"0000000000000001"}`),
				Attributes: attrs,
			},
		},
	}
	native.Identity.PID = 20
	model, err := ReduceHostClockPairs(
		"boot",
		"time:[1]",
		[]experiment.HostClockPair{
			{
				BeforeNS: 999999998,
				AfterNS:  1000000002,
				WallUTC:  base.Add(-time.Second),
			},
			{
				BeforeNS: 2999999998,
				AfterNS:  3000000002,
				WallUTC:  base.Add(time.Second),
			},
		},
	)
	require.NoError(t, err)
	window, err := model.Window(base, base.Add(10*time.Millisecond))
	require.NoError(t, err)
	return reference, []NodeResources{native}, graph, model, &window
}

func TestReferenceRequestBoundsActualWriteAndEnumeratesFullHashEBBRange(
	t *testing.T,
) {
	t.Parallel()
	reference, nodes, graph, model, window := requestPairFixture(t)
	rows, err := ReduceReferenceFetchRequests(
		reference,
		nodes,
		graph,
		model,
		window,
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	row := rows[0]
	require.Empty(t, row.Unavailable)
	require.Empty(t, row.WireUnavailable)
	require.Empty(t, row.MembershipUnavailable)
	require.Equal(t, "dingo", row.Receiver.Node)
	require.Equal(t, "native-source", row.Receiver.Observation.Source)
	require.EqualValues(t, 5, row.Receiver.Session)
	require.EqualValues(t, 2, row.ReportedLength)
	require.EqualValues(t, 3, *row.RequestedCount)
	require.Len(t, row.RequestedMembers, 3)
	require.EqualValues(t, 0, row.RequestedMembers[0].Slot)
	require.False(
		t,
		row.RequestedMembers[0].Genesis,
		"a slot-zero hash cannot become origin",
	)
	require.EqualValues(t, 40, row.RequestedMembers[1].Slot)
	require.EqualValues(t, 100, row.RequestedMembers[2].Slot)
	require.Equal(
		t,
		&HostMembership{
			EarliestNS: 2000999998,
			LatestNS:   2002000002,
			Location:   "inside",
		},
		row.WireWrite,
	)
	require.Greater(
		t,
		row.WireWrite.LatestNS,
		row.WireWrite.EarliestNS,
		"dispatch is a lower bound, never a point-valued actual write",
	)
}

func TestReferenceRequestDoesNotShiftQueuesOrGuessPeerIncarnations(
	t *testing.T,
) {
	t.Parallel()
	for _, name := range []string{"retry", "ambiguous-incarnation", "foreign-network", "foreign-boot", "foreign-time", "missing-peer", "unknown-receiver", "missing-body"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reference, nodes, graph, model, window := requestPairFixture(t)
			switch name {
			case "retry":
				o := reference.Reference[0]
				o.Sequence++
				o.UTC = o.UTC.Add(time.Microsecond)
				reference.Reference = append(reference.Reference, o)
			case "ambiguous-incarnation":
				o := nodes[0].ServedRanges[0]
				o.Attributes = map[string]json.RawMessage{}
				maps.Copy(o.Attributes, nodes[0].ServedRanges[0].Attributes)
				o.Attributes["protocol.session"] = json.RawMessage(`"6"`)
				o.Sequence = 2
				o.Attributes["range.id"] = json.RawMessage(`"0000000000000002"`)
				o.Context = json.RawMessage(`{"SpanID":"0000000000000002"}`)
				nodes[0].ServedRanges = append(nodes[0].ServedRanges, o)
			case "foreign-network":
				nodes[0].Identity.NetworkNamespace = "net:[2]"
			case "foreign-boot":
				nodes[0].Identity.BootID = "other-boot"
			case "foreign-time":
				nodes[0].Identity.TimeNamespace = "time:[2]"
			case "missing-peer":
				delete(reference.Reference[0].Fields, "peer")
			case "unknown-receiver":
				nodes = nil
			case "missing-body":
				graph = FetchBodyGraph{}
			}
			rows, err := ReduceReferenceFetchRequests(
				reference,
				nodes,
				graph,
				model,
				window,
			)
			require.NoError(t, err)
			require.Len(t, rows, len(reference.Reference))
			for _, r := range rows {
				if name == "missing-body" {
					require.NotNil(t, r.WireWrite)
					require.Nil(t, r.RequestedCount)
					require.Contains(
						t,
						r.MembershipUnavailable,
						"ancestry is incomplete",
					)
				} else {
					require.NotEmpty(t, r.Unavailable)
					require.Nil(t, r.WireWrite)
					require.Nil(t, r.Receiver)
				}
			}
		})
	}
}

func TestReferenceRequestRejectsSourceAndRangeContradictions(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"reference-source", "native-span", "zero-session", "length", "wrong-start-hash", "wrong-end-slot", "foreign-clock", "duplicate-native-range"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reference, nodes, graph, model, window := requestPairFixture(t)
			switch name {
			case "reference-source":
				reference.Reference[0].Source = "substitute"
			case "native-span":
				nodes[0].ServedRanges[0].Context = json.RawMessage(`{}`)
			case "zero-session":
				nodes[0].ServedRanges[0].Attributes["protocol.session"] = json.RawMessage(
					`"0"`,
				)
			case "length":
				reference.Reference[0].Fields["length"] = json.RawMessage(`3`)
			case "wrong-start-hash":
				nodes[0].ServedRanges[0].Attributes["range.start.hash"] = json.RawMessage(
					`"` + hex.EncodeToString(
						bytes.Repeat([]byte{0xdd}, 32),
					) + `"`,
				)
			case "wrong-end-slot":
				nodes[0].ServedRanges[0].Attributes["range.end.slot"] = json.RawMessage(
					`"101"`,
				)
			case "foreign-clock":
				model.BootID = "foreign"
			case "duplicate-native-range":
				nodes[0].ServedRanges = append(
					nodes[0].ServedRanges,
					nodes[0].ServedRanges[0],
				)
			}
			rows, err := ReduceReferenceFetchRequests(
				reference,
				nodes,
				graph,
				model,
				window,
			)
			require.Error(t, err)
			require.Nil(t, rows)
		})
	}
}

func TestRecordedReferenceDispatchCannotBecomeAnUnobservedWireTimestamp(
	t *testing.T,
) {
	t.Parallel()
	reference, _, _, _, _ := requestPairFixture(t)
	row := reference.Reference[0]
	raw, err := json.Marshal(
		map[string]any{
			"at":     row.UTC,
			"ns":     row.Namespace,
			"thread": row.Thread,
			"data":   row.Fields,
		},
	)
	require.NoError(t, err)
	directory := resourceRecordingFixture(t, false, nil, append(raw, '\n'))
	got, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, got.Nodes[0].ReferenceFetchRequests, 1)
	request := got.Nodes[0].ReferenceFetchRequests[0]
	require.Equal(t, "node", request.Observation.Source)
	require.EqualValues(t, 2, request.ReportedLength)
	require.NotEmpty(t, request.Unavailable)
	require.Nil(t, request.WireWrite)
}

func TestRecordedNativeRangePreservesActualSDKCallback(t *testing.T) {
	t.Parallel()
	_, nodes, _, _, _ := requestPairFixture(t)
	native := nodes[0].ServedRanges[0]
	raw := resourceNativeStream(t, func(tracer trace.Tracer) {
		_, span := tracer.Start(
			t.Context(),
			native.Name,
			trace.WithTimestamp(native.StartUTC),
		)
		for k, v := range native.Attributes {
			var text string
			if json.Unmarshal(v, &text) == nil {
				span.SetAttributes(attribute.String(k, text))
				continue
			}
			var value bool
			require.NoError(t, json.Unmarshal(v, &value))
			span.SetAttributes(attribute.Bool(k, value))
		}
		span.SetAttributes(
			attribute.String("range.id", span.SpanContext().SpanID().String()),
		)
		span.End(trace.WithTimestamp(native.StartUTC.Add(time.Millisecond)))
	})
	directory := resourceRecordingFixture(t, true, nil, raw)
	got, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, got.Nodes[0].ServedRanges, 1)
	received, err := readNativeServedRange("node", got.Nodes[0].ServedRanges[0])
	require.NoError(t, err)
	require.NotEmpty(t, received.Observation.Source)
	require.EqualValues(t, 5, received.Session)
	require.EqualValues(t, 100, received.End.Slot)
}

func TestReferenceRequestRetainsNoncompletionWithoutInventingDeliveredBodies(
	t *testing.T,
) {
	t.Parallel()
	for _, outcome := range []string{"no_batch", "partial", "error", "connection_closed"} {
		t.Run(outcome, func(t *testing.T) {
			t.Parallel()
			reference, nodes, graph, model, window := requestPairFixture(t)
			attrs := nodes[0].ServedRanges[0].Attributes
			attrs["range.outcome"], _ = json.Marshal(outcome)
			attrs["range.blocks_sent"] = json.RawMessage(`"0"`)
			attrs["range.reached_end"] = json.RawMessage(`false`)
			attrs["range.batch_done"] = json.RawMessage(`false`)
			rows, err := ReduceReferenceFetchRequests(
				reference,
				nodes,
				graph,
				model,
				window,
			)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.NotNil(
				t,
				rows[0].WireWrite,
				"the peer did observe the request even when no body was sent",
			)
			require.Equal(t, outcome, rows[0].Receiver.Outcome)
			require.Zero(t, rows[0].Receiver.BlocksSent)
			require.EqualValues(
				t,
				3,
				*rows[0].RequestedCount,
				"requested corpus membership is separate from serving outcome",
			)
		})
	}
	reference, nodes, graph, model, window := requestPairFixture(t)
	nodes[0].ServedRanges[0].Attributes["range.batch_done"] = json.RawMessage(
		`false`,
	)
	_, err := ReduceReferenceFetchRequests(
		reference,
		nodes,
		graph,
		model,
		window,
	)
	require.ErrorContains(t, err, "completed batch population")
}

func causalReceiptFixture(
	t *testing.T,
) ([]ReferenceFetchReceipt, []ReferenceFetchRequest, *HostClockModel, *HostWindow) {
	t.Helper()
	reference, nodes, graph, model, window := requestPairFixture(t)
	requests, err := ReduceReferenceFetchRequests(
		reference,
		nodes,
		graph,
		model,
		window,
	)
	require.NoError(t, err)
	o := reference.Reference[0]
	o.Namespace = "BlockFetch.Client.CompletedBlockFetch"
	o.Thread = "67"
	o.Sequence = 2
	o.UTC = o.UTC.Add(2 * time.Millisecond)
	o.Fields = map[string]json.RawMessage{
		"block": reference.Reference[0].Fields["head"],
		"peer":  reference.Reference[0].Fields["peer"],
	}
	return []ReferenceFetchReceipt{
		{
			Observation: o,
			Unavailable: "calendar-derived handler entry is unavailable",
		},
	}, requests, model, window
}

func TestReferenceReceiptCausalBoundsKeepMissingCalendarAndIntersectIndependentClocks(
	t *testing.T,
) {
	t.Parallel()
	receipts, requests, model, window := causalReceiptFixture(t)
	rows, err := QualifyReferenceFetchCausality(
		receipts,
		requests,
		model,
		window,
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Empty(t, rows[0].CausalUnavailable)
	require.EqualValues(t, 1, *rows[0].CausalRequestSequence)
	require.Equal(
		t,
		&HostMembership{
			EarliestNS: 2001999998,
			LatestNS:   2003000002,
			Location:   "inside",
		},
		rows[0].CausalHost,
	)
	require.Nil(
		t,
		rows[0].Host,
		"the native delay must not gain a fabricated calendar timestamp",
	)
	require.Nil(t, rows[0].CombinedHost)
	require.NotEmpty(t, rows[0].Unavailable)
	require.Nil(
		t,
		receipts[0].CausalHost,
		"the caller's rows must remain unchanged",
	)
	receipts[0].Host = &HostMembership{
		EarliestNS: 2002200000,
		LatestNS:   2002400000,
		Location:   "inside",
	}
	rows, err = QualifyReferenceFetchCausality(
		receipts,
		requests,
		model,
		window,
	)
	require.NoError(t, err)
	require.Equal(t, receipts[0].Host, rows[0].CombinedHost)
	receipts[0].Host = &HostMembership{
		EarliestNS: 2001000000,
		LatestNS:   2001500000,
		Location:   "inside",
	}
	_, err = QualifyReferenceFetchCausality(receipts, requests, model, window)
	require.ErrorContains(t, err, "contradicts verified protocol causality")
}

func TestReferenceReceiptCausalityDoesNotUseSlotsOrGuessRetries(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"full-hash", "peer", "generation", "source", "retry", "partial", "missing-clock"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			receipts, requests, model, window := causalReceiptFixture(t)
			switch name {
			case "full-hash":
				receipts[0].Observation.Fields["block"] = json.RawMessage(
					`"` + hex.EncodeToString(
						bytes.Repeat([]byte{0xdd}, 32),
					) + `"`,
				)
			case "peer":
				receipts[0].Observation.Fields["peer"] = json.RawMessage(
					`{"connectionId":"127.0.0.1:5102 127.0.0.1:5103"}`,
				)
			case "generation":
				receipts[0].Observation.Generation++
			case "source":
				receipts[0].Observation.Source = "other"
			case "retry":
				requests = append(requests, requests[0])
			case "partial":
				requests[0].Receiver.Outcome = "partial"
			case "missing-clock":
				model = nil
				window = nil
			}
			rows, err := QualifyReferenceFetchCausality(
				receipts,
				requests,
				model,
				window,
			)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.NotEmpty(t, rows[0].CausalUnavailable)
			require.Nil(t, rows[0].CausalHost)
			require.Nil(t, rows[0].CombinedHost)
		})
	}
}

func TestReferenceReceiptSingletonCausalityClassifiesMissingCalendarAfterWindow(
	t *testing.T,
) {
	t.Parallel()
	receipts, requests, model, _ := causalReceiptFixture(t)
	request := &requests[0]
	request.RequestedMembers = nil
	request.RequestedCount = nil
	request.Receiver.Start = request.Receiver.End
	request.Receiver.BlocksSent = 1
	for _, suffix := range []string{"slot", "hash"} {
		request.Receiver.Observation.Attributes["range.start."+suffix] = request.Receiver.Observation.Attributes["range.end."+suffix]
	}
	request.Receiver.Observation.Attributes["range.blocks_sent"] = json.RawMessage(
		`"1"`,
	)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window, err := model.Window(base, base.Add(1500*time.Microsecond))
	require.NoError(t, err)
	rows, err := QualifyReferenceFetchCausality(
		receipts,
		requests,
		model,
		&window,
	)
	require.NoError(t, err)
	require.Equal(t, "after", rows[0].CausalHost.Location)
	require.Nil(t, rows[0].Host)
	require.Nil(t, rows[0].CombinedHost)
	require.NotEmpty(t, rows[0].Unavailable)
	receipts[0].Observation.Fields["block"] = json.RawMessage(
		`"` + hex.EncodeToString(bytes.Repeat([]byte{0xdd}, 32)) + `"`,
	)
	rows, err = QualifyReferenceFetchCausality(
		receipts,
		requests,
		model,
		&window,
	)
	require.NoError(t, err)
	require.Nil(
		t,
		rows[0].CausalHost,
		"a singleton request identifies its full hash, not an arbitrary block at the same slot",
	)
	require.NotEmpty(t, rows[0].CausalUnavailable)
}
