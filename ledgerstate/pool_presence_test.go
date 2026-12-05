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
	"bytes"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// TestImportedPoolKeepsRelayPortAndMetadataPresence pins that a pool imported
// from a ledger-state snapshot keeps each relay's constructor, a port 0 apart
// from a null port, and metadata with an empty URL and an empty hash apart
// from absent metadata. The ledger encodes the relay port with
// encodeNullStrictMaybe and allows 0 (conway.cddl port = uint .le 65535
// inside port / nil), and spsMetadata is a StrictMaybe of [url, bytes] whose
// url may be empty.
func TestImportedPoolKeepsRelayPortAndMetadataPresence(t *testing.T) {
	t.Parallel()
	for name, metadata := range map[string]any{
		"empty-metadata":  []any{[]any{"", []byte{}}},
		"absent-metadata": []any{},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			poolHash := bytes.Repeat([]byte{0x11}, 28)
			poolMap := encodeCredentialMapEntry(
				t,
				poolHash,
				[]any{
					bytes.Repeat([]byte{0x22}, 32),
					uint64(500_000_000),
					uint64(340_000_000),
					[]uint64{1, 20},
					[]any{uint64(0), []any{uint64(0), bytes.Repeat([]byte{0x33}, 28)}},
					[]any{bytes.Repeat([]byte{0x44}, 28)},
					[]any{
						[]any{uint64(1), nil, "absent.example"},
						[]any{uint64(1), uint64(0), "zero.example"},
						[]any{uint64(0), uint64(0), []byte{127, 0, 0, 1}, nil},
						[]any{uint64(0), nil, []byte{127, 0, 0, 2}, nil},
						[]any{uint64(2), ""},
					},
					metadata,
					uint64(500_000_000),
					[]any{},
				},
			)
			emptyMap, err := cbor.Encode(map[uint64]uint64{})
			require.NoError(t, err)
			pstate, err := cbor.Encode([]any{
				cbor.RawMessage(encodeCborMap(t)),
				cbor.RawMessage(poolMap),
				cbor.RawMessage(emptyMap),
				cbor.RawMessage(emptyMap),
			})
			require.NoError(t, err)
			pools, _, err := parsePStateWithRetirements(pstate)
			require.NoError(t, err)
			require.Len(t, pools, 1)

			_, reg := poolImportModels(pools[0], 100)
			require.Equal(t, name == "empty-metadata", reg.HasMetadata())
			require.Empty(t, reg.MetadataUrl)
			require.Empty(t, reg.MetadataHash)
			want := []struct {
				relayType int
				hasPort   bool
			}{
				{lcommon.PoolRelayTypeSingleHostName, false},
				{lcommon.PoolRelayTypeSingleHostName, true},
				{lcommon.PoolRelayTypeSingleHostAddress, true},
				{lcommon.PoolRelayTypeSingleHostAddress, false},
				{lcommon.PoolRelayTypeMultiHostName, false},
			}
			require.Len(t, reg.Relays, len(want))
			for i, w := range want {
				require.NotNil(t, reg.Relays[i].Type, "relay %d type", i)
				require.Equal(t, w.relayType, *reg.Relays[i].Type, "relay %d type", i)
				require.Equal(t, w.hasPort, reg.Relays[i].HasPort(), "relay %d port", i)
				require.Zero(t, reg.Relays[i].Port, "relay %d port", i)
			}
		})
	}
}

// TestImportedPoolWithoutMetadataFieldLeavesPresenceUnknown pins that a pool
// parsed from a shape with no metadata field, the compact PoolDistr entry and
// the UTxO-HD snapshot pool params, is imported with the metadata presence
// unknown rather than recorded as absent, while pool params whose metadata
// field is null record it as absent.
func TestImportedPoolWithoutMetadataFieldLeavesPresenceUnknown(t *testing.T) {
	t.Parallel()
	poolHash := bytes.Repeat([]byte{0x11}, 28)
	encodeFields := func(fields ...any) [][]byte {
		t.Helper()
		out := make([][]byte, 0, len(fields))
		for _, f := range fields {
			b, err := cbor.Encode(f)
			require.NoError(t, err)
			out = append(out, b)
		}
		return out
	}
	vrf := bytes.Repeat([]byte{0x22}, 32)

	distr, err := cbor.Encode([]any{
		uint64(1), uint64(2), uint64(3), uint64(4), vrf,
	})
	require.NoError(t, err)
	compact, err := parsePoolDistrEntry(poolHash, distr)
	require.NoError(t, err)

	snapshot, err := parseSnapshotPoolParams(poolHash, encodeFields(
		uint64(0), uint64(0), []any{}, uint64(0), vrf,
		uint64(500_000_000), uint64(340_000_000), []uint64{1, 20},
		uint64(0),
		[]any{uint64(0), bytes.Repeat([]byte{0x33}, 28)},
	))
	require.NoError(t, err)

	var nullMetadata ParsedPool
	data, err := cbor.Encode(nil)
	require.NoError(t, err)
	require.NoError(t, parsePoolMetadata(data, &nullMetadata))

	for name, pool := range map[string]*ParsedPool{
		"compact":  compact,
		"snapshot": snapshot,
	} {
		_, reg := poolImportModels(*pool, 100)
		require.Nil(t, reg.MetadataPresent, name)
		require.False(t, reg.HasMetadata(), name)
	}
	_, reg := poolImportModels(nullMetadata, 100)
	require.NotNil(t, reg.MetadataPresent)
	require.False(t, *reg.MetadataPresent)
}
