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
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func referenceHeaderFixture(
	t *testing.T,
) (NodeResources, []NodeResources, *HostClockModel, *HostWindow) {
	t.Helper()
	origin := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	model, window, _ := admissionHostFixture(t, origin)
	identity := experiment.ProcessIdentity{
		BootID:           "boot",
		TimeNamespace:    "time:[1]",
		NetworkNamespace: "net:[1]",
	}
	reference := NodeResources{Name: "reference", Implementation: "reference", Identity: identity}
	peer := NodeResources{
		Name:           "dingo",
		Implementation: "dingo",
		Identity:       identity,
		NativeBlocks:   &NativeBlockAnalysis{},
	}
	for i, letter := range []string{"a", "b"} {
		hash := strings.Repeat(letter, 64)
		slot := uint64((i + 1) * 10)
		fields := map[string]json.RawMessage{
			"block": json.RawMessage(`"` + hash + `"`),
			"slot":  json.RawMessage(fmt.Sprint(slot)),
			"peer":  json.RawMessage(`{"connectionId":"127.0.0.1:5102 127.0.0.1:5101"}`),
		}
		reference.Reference = append(
			reference.Reference,
			ReferenceObservation{
				Source:     "reference",
				Generation: 1,
				Sequence:   uint64(i + 1),
				Thread:     "79",
				Namespace:  "ChainSync.Client.DownloadedHeader",
				UTC:        origin.Add(time.Duration((i + 1) * 100)),
				Fields:     fields,
			},
		)
		o := experiment.NativeObservation{
			Name:     "block.header.send_call",
			Source:   "native",
			Sequence: uint64(i + 10),
			StartUTC: origin.Add(time.Duration(i*100 + 50)),
			EndUTC:   origin.Add(time.Duration(i*100 + 75)),
			Attributes: map[string]json.RawMessage{
				"peer.connection_id": json.RawMessage(`"127.0.0.1:5101<->127.0.0.1:5102"`),
				"protocol.session":   json.RawMessage(`"3"`),
				"point.hash":         json.RawMessage(`"` + hash + `"`),
				"point.slot":         json.RawMessage(fmt.Sprintf(`"%d"`, slot)),
			},
		}
		peer.NativeBlocks.Blocks = append(
			peer.NativeBlocks.Blocks,
			NativeBlockLifecycle{
				Source: "native",
				Hash:   hash,
				Stages: []NativeBlockStage{{Observation: o}},
			},
		)
	}
	return reference, []NodeResources{peer}, model, &window
}

func TestReferenceHeaderNoticeBoundsUseWholePeerIncarnationFIFO(t *testing.T) {
	t.Parallel()
	reference, nodes, model, window := referenceHeaderFixture(t)
	rows, err := ReduceReferenceHeaderNotices(reference, nodes, model, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for i, row := range rows {
		require.Empty(t, row.Unavailable)
		require.NotNil(t, row.RawCallback)
		require.Equal(t, "dingo", row.NativeNode)
		require.EqualValues(t, 10+i, row.NativeSend.Sequence)
		require.EqualValues(t, 2000000000+i*100+48, row.RawCallback.EarliestNS)
		require.EqualValues(t, 2000000000+(i+1)*100+2, row.RawCallback.LatestNS)
		require.Equal(t, "inside", row.RawCallback.Location)
		require.Less(t, row.RawCallback.EarliestNS, row.LogHost.EarliestNS)
	}
}

func TestReferenceHeaderNoticeCannotGuessPartialOrReusedProtocolStreams(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"partial", "ambiguous-peer", "reused-reference-thread", "network-namespace", "time-namespace", "boot", "missing-peer", "missing-thread", "wrong-full-hash", "wrong-slot", "causal-order", "no-host-clock"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			reference, nodes, model, window := referenceHeaderFixture(t)
			switch kind {
			case "partial":
				nodes[0].NativeBlocks.Blocks = nodes[0].NativeBlocks.Blocks[:1]
			case "ambiguous-peer":
				for i := range 2 {
					copy := nodes[0].NativeBlocks.Blocks[i]
					copy.Stages = append([]NativeBlockStage(nil), copy.Stages...)
					copy.Stages[0].Observation.Attributes = maps.Clone(
						copy.Stages[0].Observation.Attributes,
					)
					copy.Stages[0].Observation.Attributes["protocol.session"] = json.RawMessage(
						`"4"`,
					)
					nodes[0].NativeBlocks.Blocks = append(nodes[0].NativeBlocks.Blocks, copy)
				}
			case "reused-reference-thread":
				for i := range 2 {
					copy := reference.Reference[i]
					copy.Thread = "80"
					copy.Sequence += 2
					reference.Reference = append(reference.Reference, copy)
				}
			case "network-namespace":
				nodes[0].Identity.NetworkNamespace = "net:[2]"
			case "time-namespace":
				nodes[0].Identity.TimeNamespace = "time:[2]"
			case "boot":
				nodes[0].Identity.BootID = "other"
			case "missing-peer":
				delete(reference.Reference[0].Fields, "peer")
				delete(reference.Reference[1].Fields, "peer")
			case "missing-thread":
				reference.Reference[0].Thread = ""
				reference.Reference[1].Thread = ""
			case "wrong-full-hash":
				reference.Reference[0].Fields["block"] = json.RawMessage(
					`"` + strings.Repeat("c", 64) + `"`,
				)
			case "wrong-slot":
				reference.Reference[0].Fields["slot"] = json.RawMessage(`11`)
			case "causal-order":
				nodes[0].NativeBlocks.Blocks[0].Stages[0].Observation.StartUTC = reference.Reference[0].UTC.Add(10 * time.Nanosecond)
			case "no-host-clock":
				model = nil
				window = nil
			}
			rows, err := ReduceReferenceHeaderNotices(reference, nodes, model, window)
			require.NoError(t, err)
			require.NotEmpty(t, rows)
			for _, row := range rows {
				require.Nil(t, row.RawCallback)
				require.NotEmpty(t, row.Unavailable)
			}
		})
	}
}

func TestReferenceHeaderNoticeRejectsNativePointSubstitution(t *testing.T) {
	t.Parallel()
	reference, nodes, model, window := referenceHeaderFixture(t)
	nodes[0].NativeBlocks.Blocks[0].Stages[0].Observation.Attributes["point.hash"] = json.RawMessage(
		`"` + strings.Repeat("c", 64) + `"`,
	)
	_, err := ReduceReferenceHeaderNotices(reference, nodes, model, window)
	require.Error(t, err)
}

func TestReferenceHeaderNoticeReconnectsKeepDistinctNativeIncarnations(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"session", "source"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			reference, nodes, model, window := referenceHeaderFixture(t)
			reference.Reference[1].Thread = "80"
			block := &nodes[0].NativeBlocks.Blocks[1]
			if kind == "session" {
				block.Stages[0].Observation.Attributes["protocol.session"] = json.RawMessage(`"4"`)
			} else {
				block.Source = "native2"
				block.Stages[0].Observation.Source = "native2"
			}
			rows, err := ReduceReferenceHeaderNotices(reference, nodes, model, window)
			require.NoError(t, err)
			require.Len(t, rows, 2)
			for _, row := range rows {
				require.NotNil(t, row.RawCallback)
				require.Empty(t, row.Unavailable)
			}
		})
	}
}
