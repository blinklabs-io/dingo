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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func referenceDispatchFixture(t *testing.T) (NodeResources, *HostClockModel, *HostWindow) {
	t.Helper()
	ref, _, model, window := referenceHeaderFixture(t)
	rising := ref.Reference[0]
	rising.Namespace = "ChainSync.ServerHeader.Update"
	rising.Fields = map[string]json.RawMessage{
		"addBlock":     json.RawMessage(`"` + strings.Repeat("a", 64) + `@10"`),
		"risingEdge":   json.RawMessage(`true`),
		"blockingRead": json.RawMessage(`false`),
		"peer":         json.RawMessage(`{"connectionId":"127.0.0.1:5102 127.0.0.1:5101"}`),
	}
	falling := rising
	falling.Sequence = 2
	falling.UTC = rising.UTC.Add(50 * time.Nanosecond)
	falling.Fields = maps.Clone(rising.Fields)
	delete(falling.Fields, "risingEdge")
	ref.Reference = []ReferenceObservation{rising, falling}
	return ref, model, window
}

func TestReferenceHeaderDispatchPairsNativeEdgesAndBoundsDriverHandoff(t *testing.T) {
	t.Parallel()
	node, model, window := referenceDispatchFixture(t)
	rows, err := ReduceReferenceHeaderDispatches(node, model, window)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	row := rows[0]
	require.NotNil(t, row.Rising)
	require.NotNil(t, row.Falling)
	require.EqualValues(t, 1, row.Rising.Sequence)
	require.EqualValues(t, 2, row.Falling.Sequence)
	require.Equal(t, ReferencePoint{Hash: strings.Repeat("a", 64), Slot: 10}, row.Point)
	require.Equal(t, "127.0.0.1:5102", row.Local)
	require.Equal(t, "127.0.0.1:5101", row.Remote)
	require.False(t, row.Rollback)
	require.False(t, row.Blocking)
	require.NotNil(t, row.DriverHandoff)
	lower, err := model.Occurrence(row.Rising.UTC, row.Rising.UTC, *window)
	require.NoError(t, err)
	upper, err := model.Occurrence(row.Falling.UTC, row.Falling.UTC, *window)
	require.NoError(t, err)
	require.Equal(t, lower.EarliestNS, row.DriverHandoff.EarliestNS)
	require.Equal(t, upper.LatestNS, row.DriverHandoff.LatestNS)
	require.Empty(t, row.Unavailable)
}

func TestReferenceHeaderDispatchPreservesRollbackOriginAndEveryPeer(t *testing.T) {
	t.Parallel()
	node, model, window := referenceDispatchFixture(t)
	for i := range node.Reference {
		o := &node.Reference[i]
		delete(o.Fields, "addBlock")
		o.Fields["rollBackTo"] = json.RawMessage(`"genesis (origin)"`)
	}
	second := append([]ReferenceObservation(nil), node.Reference...)
	for i := range second {
		second[i].Fields = maps.Clone(second[i].Fields)
		second[i].Fields["peer"] = json.RawMessage(
			`{"connectionId":"127.0.0.1:5102 127.0.0.1:5199"}`,
		)
		second[i].Sequence += 2
	}
	node.Reference = append(node.Reference, second...)
	rows, err := ReduceReferenceHeaderDispatches(node, model, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for _, row := range rows {
		require.True(t, row.Rollback)
		require.True(t, row.Point.Genesis)
		require.NotNil(t, row.DriverHandoff)
	}
	require.NotEqual(t, rows[0].Remote, rows[1].Remote)
}

func TestReferenceHeaderDispatchRetainsMissingAndUnqualifiedEdges(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"missing-start", "missing-end", "thread-reused", "generation-reused", "foreign-peer", "unreported-peer", "unreported-thread", "missing-clock", "foreign-boot", "foreign-time-namespace", "backwards-clock", "new-start"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			node, model, window := referenceDispatchFixture(t)
			switch kind {
			case "missing-start":
				node.Reference = node.Reference[1:]
			case "missing-end":
				node.Reference = node.Reference[:1]
			case "thread-reused":
				node.Reference[1].Thread = "80"
			case "generation-reused":
				node.Reference[1].Generation = 2
			case "foreign-peer":
				node.Reference[1].Fields["peer"] = json.RawMessage(
					`{"connectionId":"127.0.0.1:5102 127.0.0.1:5199"}`,
				)
			case "unreported-peer":
				delete(node.Reference[1].Fields, "peer")
			case "unreported-thread":
				node.Reference[1].Thread = ""
			case "missing-clock":
				model = nil
			case "foreign-boot":
				node.Identity.BootID = "other"
			case "foreign-time-namespace":
				node.Identity.TimeNamespace = "other"
			case "backwards-clock":
				node.Reference[1].UTC = node.Reference[0].UTC.Add(-time.Nanosecond)
			case "new-start":
				extra := node.Reference[0]
				extra.Sequence = 2
				node.Reference[1].Sequence = 3
				node.Reference = append(node.Reference[:1], extra, node.Reference[1])
			}
			rows, err := ReduceReferenceHeaderDispatches(node, model, window)
			require.NoError(t, err)
			require.NotEmpty(t, rows)
			unavailable := 0
			for _, row := range rows {
				if row.DriverHandoff == nil {
					require.NotEmpty(t, row.Unavailable)
					unavailable++
				}
			}
			require.Positive(t, unavailable)
			if kind == "new-start" {
				require.Len(t, rows, 2)
				require.Nil(t, rows[0].Falling)
				require.NotNil(t, rows[1].DriverHandoff)
			}
		})
	}
}

func TestReferenceHeaderDispatchRejectsContradictoryEnclosures(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"hash", "slot", "direction", "blocking", "duplicate", "reversed-sequence", "foreign-source", "false-rising", "origin-forward"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			node, model, window := referenceDispatchFixture(t)
			switch kind {
			case "hash":
				node.Reference[1].Fields["addBlock"] = json.RawMessage(
					`"` + strings.Repeat("b", 64) + `@10"`,
				)
			case "slot":
				node.Reference[1].Fields["addBlock"] = json.RawMessage(
					`"` + strings.Repeat("a", 64) + `@11"`,
				)
			case "direction":
				delete(node.Reference[1].Fields, "addBlock")
				node.Reference[1].Fields["rollBackTo"] = node.Reference[0].Fields["addBlock"]
			case "blocking":
				node.Reference[1].Fields["blockingRead"] = json.RawMessage(`true`)
			case "duplicate":
				node.Reference[1].Sequence = 1
			case "reversed-sequence":
				node.Reference[0].Sequence = 3
			case "foreign-source":
				node.Reference[1].Source = "other"
			case "false-rising":
				node.Reference[1].Fields["risingEdge"] = json.RawMessage(`false`)
			case "origin-forward":
				node.Reference[0].Fields["addBlock"] = json.RawMessage(`"genesis"`)
			}
			_, err := ReduceReferenceHeaderDispatches(node, model, window)
			require.Error(t, err)
		})
	}
}
