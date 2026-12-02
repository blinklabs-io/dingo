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

	"github.com/stretchr/testify/require"
)

func referenceDiffusionFixture(
	t *testing.T,
) ([]ReferenceHeaderNotice, []ReferenceFetchReceipt, []ReferenceFetchRequest, *HostWindow) {
	t.Helper()
	ref, nodes, _, _ := referenceHeaderFixture(t)
	o := ref.Reference[0]
	o.Namespace = "BlockFetch.Client.CompletedBlockFetch"
	o.Sequence = 20
	hash := strings.Repeat("a", 64)
	pointer := func(a, b int64) *HostMembership {
		return &HostMembership{EarliestNS: a, LatestNS: b, Location: "inside"}
	}
	seq := uint64(15)
	receipt := ReferenceFetchReceipt{
		Observation:           o,
		CausalRequestSequence: &seq,
		CausalHost:            pointer(145, 300),
		Host:                  pointer(240, 250),
	}
	request := ReferenceFetchRequest{
		Observation: ReferenceObservation{
			Source:     o.Source,
			Generation: o.Generation,
			Sequence:   seq,
		},
		PeerReceipt:      pointer(145, 155),
		WireWrite:        pointer(100, 150),
		RequestedMembers: []ReferencePoint{{Hash: hash, Slot: 10}},
		Receiver: &NativeServedRange{
			Client:      "127.0.0.1:5102",
			Server:      "127.0.0.1:5101",
			Observation: nodes[0].NativeBlocks.Blocks[0].Stages[0].Observation,
		},
	}
	notices := []ReferenceHeaderNotice{
		{
			Observation: ref.Reference[0],
			Point:       ReferencePoint{Hash: hash, Slot: 10},
			RawCallback: pointer(60, 80),
		},
		{
			Observation: ref.Reference[0],
			Point:       ReferencePoint{Hash: hash, Slot: 10},
			RawCallback: pointer(40, 120),
		},
	}
	notices[0].Observation.Sequence = 10
	notices[1].Observation.Sequence = 11
	window := &HostWindow{
		BootID:        "boot",
		TimeNamespace: "time:[1]",
		Start:         HostMembership{EarliestNS: 0, LatestNS: 0},
		End:           HostMembership{EarliestNS: 1000, LatestNS: 1000},
	}
	return notices, []ReferenceFetchReceipt{receipt}, []ReferenceFetchRequest{request}, window
}

func TestReferenceDiffusionBoundsFirstNoticeWriteAndSuccessfulProtocolDecode(t *testing.T) {
	t.Parallel()
	notices, receipts, requests, window := referenceDiffusionFixture(t)
	rows, err := ReduceReferenceFetchTimings(notices, receipts, requests, window)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	row := rows[0]
	require.Equal(t, []uint64{10, 11}, row.NoticeSequences)
	require.EqualValues(t, 40, row.FirstNotice.EarliestNS)
	require.EqualValues(t, 80, row.FirstNotice.LatestNS)
	require.EqualValues(t, 145, row.ProtocolDecode.EarliestNS)
	require.EqualValues(t, 250, row.ProtocolDecode.LatestNS)
	require.Equal(t, "typed_block_handler_entry", row.DecodeUpperBoundary)
	require.EqualValues(t, 15, *row.RequestSequence)
	for i, want := range [][2]int64{{20, 110}, {-5, 150}, {65, 210}} {
		require.NotNil(t, row.Timings[i].Duration)
		require.Equal(t, want[0], row.Timings[i].Duration.LowerNS)
		require.Equal(t, want[1], row.Timings[i].Duration.UpperNS)
		require.True(t, row.Timings[i].Inside)
	}
	require.False(t, row.Timings[1].Duration.OrderKnown)
}

func TestReferenceDiffusionRetainsMissingAndAmbiguousEvidence(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"calendar-unavailable", "unqualified-notice", "foreign-notice", "missing-request", "duplicate-request", "foreign-request", "missing-peer", "nil-window"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			notices, receipts, requests, window := referenceDiffusionFixture(t)
			switch kind {
			case "calendar-unavailable":
				receipts[0].Host = nil
			case "unqualified-notice":
				notices[1].RawCallback = nil
			case "foreign-notice":
				notices[1].Observation.Generation = 2
			case "missing-request":
				requests = nil
			case "duplicate-request":
				requests = append(requests, requests[0])
			case "foreign-request":
				requests[0].Observation.Generation = 2
			case "missing-peer":
				requests[0].Receiver = nil
			case "nil-window":
				window = nil
			}
			rows, err := ReduceReferenceFetchTimings(notices, receipts, requests, window)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			row := rows[0]
			switch kind {
			case "calendar-unavailable":
				require.Equal(t, "post_storage_completion_log", row.DecodeUpperBoundary)
				require.EqualValues(t, 300, row.ProtocolDecode.LatestNS)
				require.EqualValues(t, 200, row.Timings[1].Duration.UpperNS)
			case "unqualified-notice":
				require.Nil(t, row.FirstNotice)
				require.NotEmpty(t, row.FirstNoticeUnavailable)
				require.Nil(t, row.Timings[0].Duration)
				require.NotNil(t, row.Timings[1].Duration)
			case "foreign-notice":
				require.Equal(t, []uint64{10}, row.NoticeSequences)
				require.EqualValues(t, 60, row.FirstNotice.EarliestNS)
			default:
				require.Nil(t, row.ProtocolDecode)
				require.NotEmpty(t, row.Unavailable)
				require.Nil(t, row.Timings[1].Duration)
			}
		})
	}
}

func TestReferenceDiffusionRejectsContradictoryCausalMembership(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"wrong-hash", "decode-before-request", "notice-after-request"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			notices, receipts, requests, window := referenceDiffusionFixture(t)
			switch kind {
			case "wrong-hash":
				receipts[0].Observation.Fields["block"] = json.RawMessage(
					`"` + strings.Repeat("c", 64) + `"`,
				)
			case "decode-before-request":
				receipts[0].Host.LatestNS = 140
			case "notice-after-request":
				for i := range notices {
					notices[i].RawCallback.EarliestNS = 400
					notices[i].RawCallback.LatestNS = 500
				}
			}
			_, err := ReduceReferenceFetchTimings(notices, receipts, requests, window)
			require.Error(t, err)
		})
	}
}
