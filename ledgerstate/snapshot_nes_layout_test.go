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
	"github.com/stretchr/testify/require"
)

// currentEraWithNES builds the current-era wrapper
// [Bound, [tip, NewEpochState, transition]] around the given
// NewEpochState items.
func currentEraWithNES(t *testing.T, nes []any) []byte {
	t.Helper()
	bound := []any{uint64(0), uint64(1000), uint64(7)}
	tip := []any{[]any{
		uint64(555),
		uint64(10),
		bytes.Repeat([]byte{0xab}, 32),
	}}
	return mustEncodeCbor(t, []any{
		bound,
		[]any{tip, nes, uint64(0)},
	})
}

func TestParseNewEpochStateHeadLayouts(t *testing.T) {
	t.Parallel()

	const epoch = uint64(12)
	blocksPrev := map[string]uint64{}
	blocksCur := map[string]uint64{}
	epochState := []any{[]any{}, []any{}, []any{}, []any{}}

	tests := []struct {
		name string
		nes  []any
	}{
		{
			name: "epoch first",
			nes: []any{
				epoch, blocksPrev, blocksCur, epochState,
				[]any{}, []any{}, []any{},
			},
		},
		{
			name: "slot first",
			nes: []any{
				uint64(555), epoch, blocksPrev, blocksCur, epochState,
				[]any{}, nil,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			boundSlot, boundEpoch, tip, nes, gotEpoch, err :=
				parseNewEpochStateHead(currentEraWithNES(t, tc.nes))

			require.NoError(t, err)
			require.Equal(t, uint64(1000), boundSlot)
			require.Equal(t, uint64(7), boundEpoch)
			require.Equal(t, uint64(555), tip.Slot)
			require.Equal(t, epoch, gotEpoch)
			// Whatever the layout, the returned items start at the
			// epoch, so the blocks-made maps are at 1 and 2 and the
			// EpochState is at 3.
			_, err = parseBlocksMade(nes[1])
			require.NoError(t, err)
			_, err = parseBlocksMade(nes[2])
			require.NoError(t, err)
			_, err = decodeRawArray(nes[3])
			require.NoError(t, err)
			// Both layouts come back with seven items. A slot-first state
			// stores no pool distribution, so that position is a null.
			require.Len(t, nes, 7)
			if tc.name == "slot first" {
				require.Equal(t, []byte{0xf6}, nes[5])
			}
		})
	}
}

func TestPoolDistrData(t *testing.T) {
	t.Parallel()

	poolDistr := mustEncodeCbor(t, map[string]uint64{})
	null := mustEncodeCbor(t, nil)
	tests := []struct {
		name string
		nes  [][]byte
		want []byte
	}{
		{
			name: "present",
			nes:  [][]byte{nil, nil, nil, nil, nil, poolDistr},
			want: poolDistr,
		},
		{
			name: "null",
			nes:  [][]byte{nil, nil, nil, nil, nil, null},
		},
		{
			name: "undefined",
			nes:  [][]byte{nil, nil, nil, nil, nil, {0xf7}},
		},
		{
			name: "absent",
			nes:  [][]byte{nil, nil, nil, nil, nil},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := poolDistrData(tc.nes)

			if tc.want == nil {
				require.Nil(t, got)
				return
			}
			require.Equal(t, tc.want, []byte(got))
		})
	}
}

// byteKeyMap encodes a CBOR map from already-encoded keys and values.
func byteKeyMap(entries ...[2][]byte) []byte {
	out := appendCBORHead(nil, 5, uint64(len(entries)))
	for _, e := range entries {
		out = append(out, e[0]...)
		out = append(out, e[1]...)
	}
	return out
}

func testRational(t *testing.T, num, den uint64) []byte {
	t.Helper()
	return mustEncodeCbor(t, cbor.Tag{
		Number:  30,
		Content: []any{num, den},
	})
}

// testStakePoolSnapShot encodes a StakePoolSnapShot record.
func testStakePoolSnapShot(
	t *testing.T, stake, num, den uint64, vrf []byte, delegators uint64,
) []byte {
	t.Helper()
	return mustEncodeCbor(t, []any{
		stake,
		cbor.Tag{Number: 30, Content: []any{num, den}},
		[]any{},
		uint64(0),
		vrf,
		[]any{},
		uint64(0),
		uint64(340000000),
		cbor.Tag{Number: 30, Content: []any{uint64(1), uint64(100)}},
		delegators,
		[]any{uint64(0), bytes.Repeat([]byte{9}, 28)},
	})
}

func testSnapShotsWithSet(t *testing.T, set []byte) cbor.RawMessage {
	t.Helper()
	empty := mustEncodeCbor(t, []any{})
	return cbor.RawMessage(mustEncodeCbor(t, []any{
		cbor.RawMessage(empty), cbor.RawMessage(set),
		cbor.RawMessage(empty), uint64(0),
	}))
}

func TestDerivePoolDistrFromSetSnapshot(t *testing.T) {
	t.Parallel()

	poolA := bytes.Repeat([]byte{0xa1}, 28)
	poolB := bytes.Repeat([]byte{0xb2}, 28)
	poolC := bytes.Repeat([]byte{0xc3}, 28)
	vrfA := bytes.Repeat([]byte{0x0a}, 32)
	vrfB := bytes.Repeat([]byte{0x0b}, 32)
	vrfC := bytes.Repeat([]byte{0x0c}, 32)
	cred := func(b byte) []byte {
		return mustEncodeCbor(t, []any{uint64(1), bytes.Repeat([]byte{b}, 28)})
	}
	delegation := func(stake uint64, pool []byte) []byte {
		return mustEncodeCbor(t, []any{stake, pool})
	}
	// 100 lovelace of active stake: 30 with pool A and 70 with pool B.
	activeStake := byteKeyMap(
		[2][]byte{cred(1), delegation(10, poolA)},
		[2][]byte{cred(2), delegation(20, poolA)},
		[2][]byte{cred(3), delegation(70, poolB)},
	)
	pools := byteKeyMap(
		[2][]byte{
			mustEncodeCbor(t, poolA),
			testStakePoolSnapShot(t, 30, 3, 10, vrfA, 2),
		},
		[2][]byte{
			mustEncodeCbor(t, poolB),
			testStakePoolSnapShot(t, 70, 7, 10, vrfB, 1),
		},
		// Registered pool without delegators: not in the distribution.
		[2][]byte{
			mustEncodeCbor(t, poolC),
			testStakePoolSnapShot(t, 0, 0, 1, vrfC, 0),
		},
	)
	snapShot := mustEncodeCbor(t, []any{
		cbor.RawMessage(activeStake), cbor.RawMessage(pools),
	})

	for name, set := range map[string][]byte{
		"wrapped with committee": mustEncodeCbor(t, []any{
			cbor.RawMessage(snapShot), []any{},
		}),
		"bare": snapShot,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data, err := derivePoolDistrFromSetSnapshot(
				testSnapShotsWithSet(t, set),
			)
			require.NoError(t, err)
			require.NotNil(t, data)

			got, err := ParseActivePoolDistribution(data)
			require.NoError(t, err)
			require.Len(t, got, 2)
			byPool := map[string]ParsedActivePoolStake{}
			for _, p := range got {
				byPool[string(p.PoolKeyHash)] = p
			}
			a := byPool[string(poolA)]
			require.Equal(t, uint64(30), a.StakeNumerator)
			require.Equal(t, uint64(100), a.StakeDenominator)
			require.Equal(t, vrfA, a.VrfKeyHash)
			b := byPool[string(poolB)]
			require.Equal(t, uint64(70), b.StakeNumerator)
			require.Equal(t, uint64(100), b.StakeDenominator)
			require.Equal(t, vrfB, b.VrfKeyHash)
			require.NotContains(t, byPool, string(poolC))
		})
	}
}

func TestDerivePoolDistrFromSetSnapshotNotApplicable(t *testing.T) {
	t.Parallel()

	empty := mustEncodeCbor(t, []any{})
	tests := map[string]cbor.RawMessage{
		"no data": nil,
		"one snapshot": cbor.RawMessage(mustEncodeCbor(
			t, []any{cbor.RawMessage(empty)},
		)),
		"snapshot with three items": testSnapShotsWithSet(
			t, mustEncodeCbor(t, []any{
				cbor.RawMessage(byteKeyMap()),
				cbor.RawMessage(byteKeyMap()),
				cbor.RawMessage(byteKeyMap()),
			}),
		),
		"pool records of another shape": testSnapShotsWithSet(
			t, mustEncodeCbor(t, []any{
				cbor.RawMessage(byteKeyMap(
					[2][]byte{
						mustEncodeCbor(t, []any{uint64(1), bytes.Repeat([]byte{1}, 28)}),
						mustEncodeCbor(t, []any{uint64(5), bytes.Repeat([]byte{2}, 28)}),
					},
				)),
				cbor.RawMessage(byteKeyMap(
					[2][]byte{
						mustEncodeCbor(t, bytes.Repeat([]byte{2}, 28)),
						mustEncodeCbor(t, []any{uint64(1), uint64(2)}),
					},
				)),
			}),
		),
		"no pool has delegators": testSnapShotsWithSet(
			t, mustEncodeCbor(t, []any{
				cbor.RawMessage(byteKeyMap()),
				cbor.RawMessage(byteKeyMap(
					[2][]byte{
						mustEncodeCbor(t, bytes.Repeat([]byte{2}, 28)),
						testStakePoolSnapShot(t, 0, 0, 1, bytes.Repeat([]byte{3}, 32), 0),
					},
				)),
			}),
		),
	}
	for name, data := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := derivePoolDistrFromSetSnapshot(data)
			require.NoError(t, err)
			require.Nil(t, got)
		})
	}
}
