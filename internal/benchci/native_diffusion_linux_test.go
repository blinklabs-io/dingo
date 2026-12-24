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
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func diffusionFixture(t *testing.T) ([]experiment.NativeObservation, *NativeTransportAnalysis) {
	t.Helper()
	transportRows := transportFixture(t)
	transport, err := ReduceNativeTransport(transportRows)
	require.NoError(t, err)
	row := func(name string, seq uint64, start, end int64) experiment.NativeObservation {
		o := transportRows[1]
		o.Name = name
		o.Sequence = seq
		o.Attributes = maps.Clone(o.Attributes)
		o.Events = nil
		o.Clock.StartNS = &start
		o.Clock.EndNS = &end
		o.StartUTC = o.Clock.OriginUTC.Add(time.Duration(start))
		o.EndUTC = o.Clock.OriginUTC.Add(time.Duration(end))
		o.Attributes["block.hash"] = json.RawMessage(`"` + strings.Repeat("b", 64) + `"`)
		return o
	}
	notice := row("block.header.decode", 3, 50, 90)
	notice.Attributes["protocol.session"] = json.RawMessage(`"99"`)
	notice.Events = []experiment.NativeEvent{
		{
			Name:          "header.raw_received",
			UTC:           notice.StartUTC,
			ClockRecorded: true,
			Monotonic:     true,
			OffsetNS:      notice.Clock.StartNS,
		},
	}
	other := row("block.header.decode", 4, 70, 95)
	other.Attributes["protocol.session"] = json.RawMessage(`"100"`)
	other.Attributes["peer.connection_id"] = json.RawMessage(`"127.0.0.1:5101<->127.0.0.1:5103"`)
	other.Events = []experiment.NativeEvent{
		{
			Name:          "header.raw_received",
			UTC:           other.StartUTC,
			ClockRecorded: true,
			Monotonic:     true,
			OffsetNS:      other.Clock.StartNS,
		},
	}
	decode := row("block.body.decode", 5, 320, 325)
	decode.Attributes["protocol.session"] = json.RawMessage(`"101"`)
	failed := row("block.header.decode", 6, 30, 40)
	failed.Attributes["protocol.session"] = json.RawMessage(`"102"`)
	delete(failed.Attributes, "block.hash")
	return []experiment.NativeObservation{decode, other, notice, failed}, transport
}

func TestNativeDiffusionJoinsActualConsumerDecodeAndAllPeerNotices(t *testing.T) {
	t.Parallel()
	rows, transport := diffusionFixture(t)
	got, err := ReduceNativeDiffusion(rows, transport)
	require.NoError(t, err)
	require.Len(t, got.Notices, 3)
	require.Len(t, got.Fetches, 1)
	f := got.Fetches[0]
	require.Equal(t, []uint64{3, 4}, f.NoticeSequences)
	require.EqualValues(t, 3, *f.FirstNotice)
	require.EqualValues(t, 1, *f.RequestSequence)
	require.Equal(t, []uint64{5}, f.ConsumerSequences)
	// Independent boundaries: notice 50, Write entry 170, return 200,
	// application decoder return 325; protocol decoder return is 300.
	for i, want := range []int64{120, 150, 155, 125, 275} {
		require.Equal(t, want, *f.Timings[i].DurationNS)
		require.True(t, f.Timings[i].Forward)
	}
	require.Equal(t, "span.end", f.Timings[2].To.Event)
	require.Empty(t, f.Unavailable)
}

func TestNativeDiffusionRetainsAmbiguousMissingAndForeignEvidence(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"source", "connection", "session", "receive", "duplicate", "failed", "missing-clock", "unknown-notice-clock", "foreign-notice", "wrong-notice-hash", "reversed", "origin", "body-without-request"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			rows, transport := diffusionFixture(t)
			switch kind {
			case "source":
				rows[0].Source = "foreign"
			case "connection":
				rows[0].Attributes["peer.connection_id"] = json.RawMessage(`"different"`)
			case "session":
				rows[0].Attributes["peer.session"] = json.RawMessage(`"9"`)
			case "receive":
				rows[0].Attributes["receive.id"] = json.RawMessage(`"9"`)
			case "duplicate":
				extra := rows[0]
				extra.Sequence = 7
				rows = append(rows, extra)
			case "failed":
				delete(rows[0].Attributes, "block.hash")
			case "missing-clock":
				rows[0].Clock.Recorded = false
			case "unknown-notice-clock":
				rows[1].Events[0].OffsetNS = nil
			case "foreign-notice":
				rows[2].Source = "foreign"
			case "wrong-notice-hash":
				rows[2].Attributes["block.hash"] = json.RawMessage(`"` + strings.Repeat("c", 64) + `"`)
			case "reversed":
				v := int64(20)
				rows[0].Clock.EndNS = &v
			case "origin":
				changed := rows[0].Clock.OriginUTC.Add(time.Second)
				rows[0].Clock.OriginUTC = &changed
			case "body-without-request":
				transport.Bodies[0].RequestAttempt = nil
				transport.Bodies[0].Observation.Attributes["request.id"] = json.RawMessage(`"0"`)
			}
			got, err := ReduceNativeDiffusion(rows, transport)
			require.NoError(t, err)
			require.Len(t, got.Fetches, 1)
			f := got.Fetches[0]
			switch kind {
			case "unknown-notice-clock":
				require.Nil(t, f.FirstNotice)
				require.NotEmpty(t, f.FirstNoticeUnavailable)
				require.Nil(t, f.Timings[0].DurationNS)
			case "foreign-notice", "wrong-notice-hash":
				require.EqualValues(t, 4, *f.FirstNotice)
				require.EqualValues(t, 100, *f.Timings[0].DurationNS)
			case "reversed":
				require.EqualValues(t, -150, *f.Timings[2].DurationNS)
				require.False(t, f.Timings[2].Forward)
			default:
				require.Nil(t, f.Timings[2].DurationNS)
				require.NotEmpty(t, f.Timings[2].Unavailable)
			}
		})
	}
}

func TestNativeDiffusionRejectsConflictingIdentityAndDuplicateBoundaries(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"hash", "duplicate-boundary", "duplicate-observation"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			rows, transport := diffusionFixture(t)
			switch kind {
			case "hash":
				rows[0].Attributes["block.hash"] = json.RawMessage(
					`"` + strings.Repeat("c", 64) + `"`,
				)
			case "duplicate-boundary":
				rows[2].Events = append(slices.Clone(rows[2].Events), rows[2].Events[0])
			case "duplicate-observation":
				rows = append(rows, rows[0])
			}
			_, err := ReduceNativeDiffusion(rows, transport)
			require.Error(t, err)
		})
	}
}
