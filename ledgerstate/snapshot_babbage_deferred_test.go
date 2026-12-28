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

package ledgerstate

import (
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// TestParseSnapshotDataRefusesBabbageUnreadableDeferredState pins that a
// Babbage state whose certificate state, stake snapshots or NonMyopic the
// import cannot read is refused while parsing, as unimportable, rather than
// only once the import runs: by then a bootstrap has chosen import and can no
// longer replay the ledger instead.
func TestParseSnapshotDataRefusesBabbageUnreadableDeferredState(t *testing.T) {
	t.Parallel()
	emptyMap := map[uint64]uint64{}
	gov := babbageGovState(t, emptyMap, emptyMap, []any{uint64(0)})
	// The accounts UMap is an array, as the pending-state check requires,
	// but its credential map is not a map.
	badAccounts := babbageCertStateWith(t, mustEncodeCbor(t, []any{
		[]any{uint64(5), emptyMap},
		emptyMap,
		emptyMap,
		[]any{emptyMap, emptyMap, uint64(0), uint64(0)},
	}))
	snap := []any{emptyMap, emptyMap}
	cases := map[string]struct {
		certState cbor.RawMessage
		parts     babbageEpochParts
		want      string
	}{
		"unreadable accounts": {
			certState: badAccounts,
			want:      "parsing cert state",
		},
		"unreadable stake snapshot": {
			parts: babbageEpochParts{
				snapShots: []any{snap, emptyMap, emptyMap},
			},
			want: "parsing stake snapshots",
		},
		"snapshot fee pot above the UTxO fees": {
			parts: babbageEpochParts{
				snapShots: []any{snap, snap, snap, uint64(5)},
			},
			want: "fee pot",
		},
		"unreadable NonMyopic reward pot": {
			parts: babbageEpochParts{
				nonMyopic: []any{emptyMap, []any{uint64(0), uint64(0)}},
			},
			want: "non-myopic reward pot",
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			certState := c.certState
			if certState == nil {
				certState = babbageCertState(t)
			}
			data := babbageSnapshotDataParts(
				t, gov, certState, emptyMap, c.parts, true, false,
			)
			_, err := ParseSnapshotBytes(data)
			require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
			require.ErrorContains(t, err, c.want)
		})
	}
}

// TestParseSnapshotDataRefusesBabbageUnlinkedEraBounds pins that a Babbage
// state whose telescope navigates to its current era but whose era bounds do
// not link is refused while parsing, as the import would refuse it.
func TestParseSnapshotDataRefusesBabbageUnlinkedEraBounds(t *testing.T) {
	t.Parallel()
	emptyMap := map[uint64]uint64{}
	gov := babbageGovState(t, emptyMap, emptyMap, []any{uint64(0)})
	data := babbageSnapshotDataParts(
		t, gov, babbageCertState(t), emptyMap, babbageEpochParts{},
		false, false,
	)
	var outer []cbor.RawMessage
	_, err := cbor.Decode(data, &outer)
	require.NoError(t, err)
	var telescope []cbor.RawMessage
	_, err = cbor.Decode(outer[0], &telescope)
	require.NoError(t, err)
	// Byron ends at slot 5 epoch 5, but Shelley starts at slot 0 epoch 0.
	telescope[0] = mustEncodeCbor(t, []any{
		[]any{uint64(0), uint64(0), uint64(0)},
		[]any{uint64(5), uint64(5), uint64(5)},
	})
	outer[0] = mustEncodeCbor(t, telescope)
	_, err = ParseSnapshotBytes(mustEncodeCbor(t, outer))
	require.ErrorIs(t, err, ErrPreConwaySnapshotUnsupported)
	require.ErrorContains(t, err, "extracting era bounds")
}
