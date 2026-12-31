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

package ledger

import (
	"encoding/hex"
	"math/big"
	"net"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

const (
	// poolParamsOwners is the two-owner set the seeded pool registers, without
	// its tag, and poolParamsSetTag is the tag.
	poolParamsOwners = "82" +
		"581c" + "33333333333333333333333333333333333333333333333333333333" +
		"581c" + "44444444444444444444444444444444444444444444444444444444"
	poolParamsSetTag = "d90102"
	// poolStateTaggedOwners and poolStatePlainOwners are the devnet pool's
	// one-owner set in a recorded GetPoolState reply.
	poolStateTaggedOwners = "d9010281581c"
	poolStatePlainOwners  = "81581c"
)

// inEra asks query in era.
func inEra(
	query *olocalstatequery.BlockQuery,
	era eras.EraDesc,
) *olocalstatequery.BlockQuery {
	query.Query.(*olocalstatequery.ShelleyQuery).Era = era.Id
	return query
}

// putEpochInEra records epoch (100 slots long, from epoch*100) as an epoch of
// era.
func putEpochInEra(
	t *testing.T,
	ls *LedgerState,
	epoch uint64,
	era eras.EraDesc,
) {
	t.Helper()
	require.NoError(t, seedDB(t, ls.db).SetEpoch(
		epoch*100, epoch, nil, nil, nil, nil, era.Id, 1, 100, nil,
	))
}

// setLedgerEra puts the ledger in era, with pparams as the protocol
// parameters in force (nil is a state whose version cannot be read). A direct
// query reads its era from the published state, which is all this sets.
func setLedgerEra(
	ls *LedgerState,
	era eras.EraDesc,
	pparams lcommon.ProtocolParameters,
) {
	ls.currentEra = era
	ls.currentPParams = pparams
	ls.publishSnapshotsLocked()
}

// setProtocolMajorEra puts the ledger in the era a protocol version belongs to
// and gives it that version, for tests that vary the version a ledger runs at.
func setProtocolMajorEra(t *testing.T, ls *LedgerState, major uint) {
	t.Helper()
	era := eras.ShelleyEraDesc
	for _, tc := range poolParamsEraCases {
		if tc.era.MinMajorVersion <= major {
			era = tc.era
		}
	}
	setLedgerEra(ls, era, conwayPParamsAt(major))
}

// conwayPParamsAt is Conway parameters of the given protocol major version.
func conwayPParamsAt(major uint) lcommon.ProtocolParameters {
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = major
	return pp
}

// poolParamsWire is the GetStakePoolParams reply for the pool
// seedStakePoolParamsPool registers (0x11 repeated): the era wrapper, a map
// of one pool, and the nine-element record, or ten with the BLS key spliced in
// as the third element.
func poolParamsWire(t *testing.T, tagSets bool, withBlsKey bool) string {
	t.Helper()
	tag := ""
	if tagSets {
		tag = poolParamsSetTag
	}
	count, bls := "89", ""
	if withBlsKey {
		count = "8a"
		// A LeiosKey is a two-element array of the key and its proof.
		bls = "82" + "5860" + strings.Repeat("66", 96) +
			"5830" + strings.Repeat("77", 48)
	}
	return hex.EncodeToString(hexBytes(t,
		"81", // era wrapper
		"a1", // one pool
		"581c"+strings.Repeat("11", 28),
		count,
		"581c"+strings.Repeat("11", 28),   // operator
		"5820"+strings.Repeat("aa", 32),   // vrf
		bls,                               // BLS key, from version 12
		"1a000f4240",                      // pledge 1000000
		"1a1443fd00",                      // cost 340000000
		"d81e82030a",                      // margin 3/10
		"581de0"+strings.Repeat("22", 28), // key-hash reward account
		tag, poolParamsOwners,
		"82", // relays
		"8400190bb9440101a8c0f6",
		"8301190bb96d72656c61792e6578616d706c65",
		"82", "6e68747470733a2f2f612e696f2f70", // metadata url
		"5820"+strings.Repeat("55", 32),
	))
}

// seedStakePoolParamsPoolWithBlsKey is seedStakePoolParamsPool for a pool that
// has also registered a BLS key.
func seedStakePoolParamsPoolWithBlsKey(
	t *testing.T,
	ls *LedgerState,
	poolKeyHash []byte,
) {
	t.Helper()
	vrf := repeatedBytes(32, 0xAA)
	reward := repeatedBytes(28, 0x22)
	ipv4 := net.IP{1, 1, 168, 192}
	margin := &dbtypes.Rat{Rat: big.NewRat(3, 10)}
	relays := []models.PoolRegistrationRelay{
		{Ipv4: &ipv4, Port: 3001},
		{Hostname: "relay.example", Port: 3001},
	}
	owners := []models.PoolRegistrationOwner{
		{KeyHash: repeatedBytes(28, 0x44)},
		{KeyHash: repeatedBytes(28, 0x33)},
	}
	require.NoError(t, fxImportPool(t, ls.db, t.Context(), nil, &models.Pool{
		PoolKeyHash:   poolKeyHash,
		VrfKeyHash:    vrf,
		RewardAccount: reward,
		Margin:        margin,
		Pledge:        dbtypes.Uint64(1_000_000),
		Cost:          dbtypes.Uint64(340_000_000),
	}, &models.PoolRegistration{
		PoolKeyHash:             poolKeyHash,
		VrfKeyHash:              vrf,
		RewardAccount:           reward,
		Margin:                  margin,
		Pledge:                  dbtypes.Uint64(1_000_000),
		Cost:                    dbtypes.Uint64(340_000_000),
		MetadataUrl:             "https://a.io/p",
		MetadataHash:            repeatedBytes(32, 0x55),
		Owners:                  owners,
		Relays:                  relays,
		LeiosKeyPublic:          repeatedBytes(96, 0x66),
		LeiosKeyPossessionProof: repeatedBytes(48, 0x77),
		AddedSlot:               1,
	}))
}

// poolParamsEraCases are the eras whose encoding the reference fixes by the
// era's lowest protocol version: sets are tagged from Conway (9) and the BLS
// key is present from Dijkstra (12).
var poolParamsEraCases = []struct {
	era     eras.EraDesc
	tagSets bool
	bls     bool
}{
	{eras.ShelleyEraDesc, false, false},
	{eras.AllegraEraDesc, false, false},
	{eras.MaryEraDesc, false, false},
	{eras.AlonzoEraDesc, false, false},
	{eras.BabbageEraDesc, false, false},
	{eras.ConwayEraDesc, true, false},
	{eras.DijkstraEraDesc, true, true},
}

// TestQueryStakePoolParams_EncodingFollowsLedgerEra pins the whole reply to the
// era the ledger state is in, whatever the protocol parameters on hand say:
// none readable, or those of the opposite side of both thresholds.
func TestQueryStakePoolParams_EncodingFollowsLedgerEra(t *testing.T) {
	t.Parallel()

	for _, tc := range poolParamsEraCases {
		for name, pparams := range map[string]lcommon.ProtocolParameters{
			"unreadable pparams": nil,
			"pparams of version 8 and 12": func() lcommon.ProtocolParameters {
				// Opposite the era on each side of the thresholds.
				if tc.tagSets {
					return conwayPParamsAt(8)
				}
				return conwayPParamsAt(12)
			}(),
		} {
			t.Run(tc.era.Name+"/"+name, func(t *testing.T) {
				t.Parallel()
				ls := newStakePoolStateLedger(t)
				setLedgerEra(ls, tc.era, pparams)
				pool := repeatedBytes(28, 0x11)
				if tc.bls {
					seedStakePoolParamsPoolWithBlsKey(t, ls, pool)
				} else {
					seedStakePoolParamsPool(t, ls, pool, 0)
				}

				got, err := ls.Query(
					t.Context(),
					inEra(stakePoolParamsQuery(pool), tc.era),
					QueryPoint{},
				)
				require.NoError(t, err)
				wire, err := cbor.Encode(got)
				require.NoError(t, err)
				// The reply converts the stored pool state, which keeps no
				// proof of possession, so it never carries the BLS key.
				require.Equal(
					t,
					poolParamsWire(t, tc.tagSets, false),
					hex.EncodeToString(wire),
				)
			})
		}
	}
}

// TestQueryPoolState_EncodingFollowsLedgerEra is the same pin for GetPoolState,
// against the node's recorded reply with its tagged owner set made plain for
// the eras before Conway.
func TestQueryPoolState_EncodingFollowsLedgerEra(t *testing.T) {
	t.Parallel()
	require.Contains(t, poolStateNodeRetiring, poolStateTaggedOwners)

	for _, tc := range poolParamsEraCases {
		want := poolStateNodeRetiring
		if !tc.tagSets {
			want = strings.ReplaceAll(
				want, poolStateTaggedOwners, poolStatePlainOwners,
			)
		}
		for name, pparams := range map[string]lcommon.ProtocolParameters{
			"unreadable pparams": nil,
			"pparams of the opposite side": func() lcommon.ProtocolParameters {
				if tc.tagSets {
					return conwayPParamsAt(8)
				}
				return conwayPParamsAt(12)
			}(),
		} {
			t.Run(tc.era.Name+"/"+name, func(t *testing.T) {
				t.Parallel()
				ls := newPoolStateTimeline(t)
				setLedgerEra(ls, tc.era, pparams)
				pool := poolStateDevnetBytes(t, poolStateDevnetPoolHex)
				require.Equal(
					t,
					want,
					runPoolStateHex(
						t,
						ls,
						inEra(poolStateQuery([][]byte{pool}), tc.era),
						QueryPoint{},
					),
				)
			})
		}
	}
}

// stakePoolStateWire is the GetStakePoolState reply, with delegators, for the
// pool seedStakePoolParamsPool registers (0x11 repeated) and the delegator
// seedActiveDelegator adds (0x60 repeated): the era wrapper, a map of one
// pool, and the fourteen-element entry.
func stakePoolStateWire(t *testing.T, tagSets bool) string {
	t.Helper()
	tag := ""
	if tagSets {
		tag = poolParamsSetTag
	}
	return hex.EncodeToString(hexBytes(t,
		"81", // era wrapper
		"a1", // one pool
		"581c"+strings.Repeat("11", 28),
		"8e",
		"5820"+strings.Repeat("aa", 32),     // vrf
		"f6",                                // no BLS key
		"1a000f4240",                        // pledge 1000000
		"1a1443fd00",                        // cost 340000000
		"d81e82030a",                        // margin 3/10
		"8200581c"+strings.Repeat("22", 28), // reward credential
		tag, poolParamsOwners,
		"82", // relays
		"8400190bb9440101a8c0f6",
		"8301190bb96d72656c61792e6578616d706c65",
		"82", "6e68747470733a2f2f612e696f2f70", // metadata url
		"5820"+strings.Repeat("55", 32),
		"00", // deposit
		"01", // one delegator
		tag, "81", "8200581c"+strings.Repeat("60", 28),
		"f6", "f6",
	))
}

// TestQueryStakePoolState_EncodingFollowsLedgerEra is the same pin for
// GetStakePoolState, whose owner and delegator sets are both affected.
func TestQueryStakePoolState_EncodingFollowsLedgerEra(t *testing.T) {
	t.Parallel()

	for _, tc := range poolParamsEraCases {
		for name, pparams := range map[string]lcommon.ProtocolParameters{
			"unreadable pparams": nil,
			"pparams of the opposite side": func() lcommon.ProtocolParameters {
				if tc.tagSets {
					return conwayPParamsAt(8)
				}
				return conwayPParamsAt(12)
			}(),
		} {
			t.Run(tc.era.Name+"/"+name, func(t *testing.T) {
				t.Parallel()
				ls := newStakePoolStateLedger(t)
				setLedgerEra(ls, tc.era, pparams)
				pool := repeatedBytes(28, 0x11)
				seedStakePoolParamsPool(t, ls, pool, 0)
				seedActiveDelegator(
					t, ls, repeatedBytes(28, 0x60), 0, pool, true,
				)

				got, err := ls.Query(
					t.Context(),
					inEra(stakePoolStateQuery(true, [][]byte{pool}), tc.era),
					QueryPoint{},
				)
				require.NoError(t, err)
				wire, err := cbor.Encode(got)
				require.NoError(t, err)
				require.Equal(
					t,
					stakePoolStateWire(t, tc.tagSets),
					hex.EncodeToString(wire),
				)
			})
		}
	}
}

// TestPoolParamsEncoding_PinnedPastEraWithoutPParamsRow reads a point in a
// Babbage epoch from a ledger that has since moved to Conway. The epoch has no
// persisted protocol-parameter row, so the version on hand is the live one,
// which tags sets; the reference encodes by the era of the state it reads, so
// the owners are a plain array.
func TestPoolParamsEncoding_PinnedPastEraWithoutPParamsRow(t *testing.T) {
	t.Parallel()

	// setup makes epoch 0 a Babbage epoch with no pparams row, under live
	// Conway parameters.
	setup := func(t *testing.T, ls *LedgerState) {
		t.Helper()
		putEpochInEra(t, ls, 0, eras.BabbageEraDesc)
		ls.currentPParams = conwayPParamsAt(10)
		ls.publishSnapshotsLocked()
	}

	t.Run("GetStakePoolParams", func(t *testing.T) {
		t.Parallel()
		ls := newStakePoolStateLedger(t)
		placeStakePoolStateTip(t, ls, 160)
		setup(t, ls)
		at := poolStateAt(60)
		seedBlockAtSlot(t, ls, 60, at.Hash)
		pool := repeatedBytes(28, 0x11)
		seedStakePoolParamsPool(t, ls, pool, 0)

		got, err := ls.Query(
			t.Context(),
			inEra(stakePoolParamsQuery(pool), eras.BabbageEraDesc),
			at,
		)
		require.NoError(t, err)
		wire, err := cbor.Encode(got)
		require.NoError(t, err)
		require.Equal(
			t, poolParamsWire(t, false, false), hex.EncodeToString(wire),
		)
	})

	t.Run("GetStakePoolState", func(t *testing.T) {
		t.Parallel()
		ls := newStakePoolStateLedger(t)
		placeStakePoolStateTip(t, ls, 160)
		setup(t, ls)
		at := poolStateAt(60)
		seedBlockAtSlot(t, ls, 60, at.Hash)
		pool := repeatedBytes(28, 0x11)
		seedStakePoolParamsPool(t, ls, pool, 0)
		seedActiveDelegator(t, ls, repeatedBytes(28, 0x60), 0, pool, true)

		got, err := ls.Query(
			t.Context(),
			inEra(
				stakePoolStateQuery(true, [][]byte{pool}),
				eras.BabbageEraDesc,
			),
			at,
		)
		require.NoError(t, err)
		wire, err := cbor.Encode(got)
		require.NoError(t, err)
		require.Equal(
			t, stakePoolStateWire(t, false), hex.EncodeToString(wire),
		)
	})

	t.Run("GetPoolState", func(t *testing.T) {
		t.Parallel()
		ls := newPoolStateTimeline(t)
		setup(t, ls)
		// Slot 60 is inside epoch 0, where the pool has registered and
		// re-registered, so its state is the recorded reply for that point.
		require.Contains(
			t, poolStateNodeInEpochReregistered, poolStateTaggedOwners,
		)
		require.Equal(
			t,
			strings.ReplaceAll(
				poolStateNodeInEpochReregistered,
				poolStateTaggedOwners,
				poolStatePlainOwners,
			),
			runPoolStateHex(
				t,
				ls,
				inEra(
					poolStateQuery([][]byte{
						poolStateDevnetBytes(t, poolStateDevnetPoolHex),
					}),
					eras.BabbageEraDesc,
				),
				poolStateAt(60),
			),
		)
	})
}

// TestPoolParamsEncoding_HeldQueryViewUsesFrozenEra reads through a query view
// acquired in a Babbage epoch after the live ledger has moved to Conway. The
// frozen epoch has no persisted protocol-parameter row, so the version on hand
// is the live one, which tags sets; the view answers in the era it froze, so
// the owners are a plain array, while a direct query answers in Conway.
func TestPoolParamsEncoding_HeldQueryViewUsesFrozenEra(t *testing.T) {
	t.Parallel()

	ls, db := newDiskTestLedger(t)
	ls.config.CardanoNodeConfig = newTestEraHistoryCfg(t)
	ls.currentPParams = conwayPParamsAt(10)
	pool := repeatedBytes(28, 0x11)
	seedStakePoolParamsPool(t, ls, pool, 0)
	view := freezeEpochThenCrossBoundary(
		t, ls, db, eras.BabbageEraDesc, eras.ConwayEraDesc,
	)

	viewed, err := view.Query(
		t.Context(),
		inEra(stakePoolParamsQuery(pool), eras.BabbageEraDesc),
		0,
	)
	require.NoError(t, err)
	wire, err := cbor.Encode(viewed)
	require.NoError(t, err)
	require.Equal(
		t, poolParamsWire(t, false, false), hex.EncodeToString(wire),
	)

	// The live ledger answers at its own tip in epoch 6.
	setStakePoolParamsLiveState(ls, 6, 600, 650)
	live, err := ls.Query(
		t.Context(),
		inEra(stakePoolParamsQuery(pool), eras.ConwayEraDesc),
		QueryPoint{},
	)
	require.NoError(t, err)
	wire, err = cbor.Encode(live)
	require.NoError(t, err)
	require.Equal(
		t, poolParamsWire(t, true, false), hex.EncodeToString(wire),
	)
}

// TestPoolParamsEncoding_UsesCheckedEra answers each pool query directly with
// the era the dispatcher checked it in, Babbage, carried by the context, on a
// ledger whose live era is now Conway: an era transition after the check does
// not change the encoding, so the sets stay untagged.
func TestPoolParamsEncoding_UsesCheckedEra(t *testing.T) {
	t.Parallel()

	answer := func(
		t *testing.T,
		ls *LedgerState,
		query *olocalstatequery.BlockQuery,
	) string {
		t.Helper()
		got, err := ls.queryShelleyLeaf(
			withQueryEra(t.Context(), &eras.BabbageEraDesc),
			query.Query.(*olocalstatequery.ShelleyQuery).Query,
			QueryPoint{},
			nil,
			0,
		)
		require.NoError(t, err)
		wire, err := cbor.Encode(got)
		require.NoError(t, err)
		return hex.EncodeToString(wire)
	}

	t.Run("GetStakePoolParams", func(t *testing.T) {
		t.Parallel()
		ls := newStakePoolStateLedger(t)
		setLedgerEra(ls, eras.ConwayEraDesc, conwayPParamsAt(10))
		pool := repeatedBytes(28, 0x11)
		seedStakePoolParamsPool(t, ls, pool, 0)
		require.Equal(
			t,
			poolParamsWire(t, false, false),
			answer(t, ls, stakePoolParamsQuery(pool)),
		)
	})

	t.Run("GetPoolState", func(t *testing.T) {
		t.Parallel()
		ls := newPoolStateTimeline(t)
		setLedgerEra(ls, eras.ConwayEraDesc, conwayPParamsAt(10))
		require.Equal(
			t,
			strings.ReplaceAll(
				poolStateNodeRetiring,
				poolStateTaggedOwners,
				poolStatePlainOwners,
			),
			answer(t, ls, poolStateQuery([][]byte{
				poolStateDevnetBytes(t, poolStateDevnetPoolHex),
			})),
		)
	})

	t.Run("GetStakePoolState", func(t *testing.T) {
		t.Parallel()
		ls := newStakePoolStateLedger(t)
		setLedgerEra(ls, eras.ConwayEraDesc, conwayPParamsAt(10))
		pool := repeatedBytes(28, 0x11)
		seedStakePoolParamsPool(t, ls, pool, 0)
		seedActiveDelegator(t, ls, repeatedBytes(28, 0x60), 0, pool, true)
		require.Equal(
			t,
			stakePoolStateWire(t, false),
			answer(t, ls, stakePoolStateQuery(true, [][]byte{pool})),
		)
	})
}
