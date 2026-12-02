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
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestGHCHostClockJoinsNativeLiveMemoryAndSnapshotWrites(t *testing.T) {
	t.Parallel()
	log, err := ReadGHCEventLog(bytes.NewReader(ghcNativeFixture(42)))
	require.NoError(t, err)
	analysis, err := ReduceGHCCollections(log, 42)
	require.NoError(t, err)
	at := analysis.WallAnchors[0].WallUTC
	model, err := ReduceHostClockPairs(
		"boot",
		"time:[1]",
		[]experiment.HostClockPair{
			{
				BeforeNS: 999_999_998,
				AfterNS:  1_000_000_002,
				WallUTC:  at.Add(-time.Second),
			},
			{
				BeforeNS: 2_999_999_998,
				AfterNS:  3_000_000_002,
				WallUTC:  at.Add(time.Second),
			},
		},
	)
	require.NoError(t, err)
	window, err := model.Window(at.Add(50), at.Add(300))
	require.NoError(t, err)
	rows, err := QualifyGHCHostCollections(analysis, *model, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.True(t, rows[0].Inside)
	require.EqualValues(t, 40, rows[0].NativeDurationNS)
	require.EqualValues(t, 2_000_000_078, rows[0].Start.EarliestNS)
	require.EqualValues(t, 2_000_000_102, rows[0].Start.LatestNS)
	require.EqualValues(t, 2_000_000_138, rows[0].Live.EarliestNS)
	require.EqualValues(t, 2_000_000_162, rows[0].Live.LatestNS)
	require.Nil(t, rows[1].Live)
	for _, tc := range []struct {
		end      time.Duration
		relation string
	}{{170, "during"}, {150, "boundary"}, {130, "outside"}} {
		t.Run(tc.relation, func(t *testing.T) {
			observations := []ReferenceObservation{
				{
					Source:     "reference",
					Generation: 1,
					Sequence:   7,
					UTC:        at.Add(tc.end),
					Namespace:  "ChainDB.LedgerEvent.Snapshot.TookSnapshot",
					Fields: map[string]json.RawMessage{
						"enclosedTime": json.RawMessage(`{"edge":0.000000070}`),
					},
				},
			}
			snapshots, err := ReduceReferenceSnapshots(
				observations,
				UTCBound{},
				UTCWindow{},
			)
			require.NoError(t, err)
			require.Nil(t, snapshots[0].Start)
			require.NotEmpty(t, snapshots[0].Unavailable)
			host, err := QualifyReferenceHostSnapshots(
				snapshots,
				*model,
				window,
			)
			require.NoError(t, err)
			require.Len(t, host, 1)
			require.True(t, host[0].CompletionInside)
			live, err := correlateGHCHostSnapshots(analysis, rows, host)
			require.NoError(t, err)
			require.Len(t, live, 1)
			require.EqualValues(t, 4096, live[0].LiveBytes)
			require.Equal(t, tc.relation, live[0].SnapshotRelation)
			require.Equal(t, "during", live[0].IOSnapshotRelation)
			require.Equal(t, []uint64{7}, live[0].IOSnapshotCompletions)
			require.Equal(t, uint64(0), live[0].Collection)
		})
	}
	analysis.WallAnchors[0].WallUTC = analysis.WallAnchors[0].WallUTC.Add(
		-2 * time.Second,
	)
	rows, err = QualifyGHCHostCollections(analysis, *model, window)
	require.ErrorContains(t, err, "coverage")
	require.Nil(t, rows)
}
