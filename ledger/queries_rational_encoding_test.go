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
	"bytes"
	"encoding/hex"
	"fmt"
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// The ledger writes a plain Rational with encodeRatio, which carries the tag
// 30 only from encoding version 9 and writes a bare [numerator, denominator]
// below it. A query result is encoded at the lowest protocol version of the
// ledger's era: 5 for Alonzo, 7 for Babbage, 9 for Conway, 12 for Dijkstra.
// The expected bytes below are literal.
const (
	taggedOne  = "d81e820101" // 1/1 from Conway
	plainOne   = "820101"     // 1/1 before Conway
	taggedZero = "d81e820001" // 0/1 from Conway
	plainZero  = "820001"     // 0/1 before Conway
)

// rewardProvenanceReply is the GetRewardProvenance reply with zero as the
// encoding of both of its rationals.
func rewardProvenanceReply(zero string) string {
	return "81" + "90" +
		"00" + "a0" + "00" + "00" + "00" + "00" + "00" + "00" +
		zero + "00" + zero +
		"00" + "00" + "00" + "a0" + "a0"
}

// rationalLedger is the single-pool fixture the PoolDistr2 byte tests use,
// in era. A nonzero major sets the protocol parameters in force to that
// version; zero leaves them unset, so their version cannot be read.
func rationalLedger(t *testing.T, era eras.EraDesc, major uint) *LedgerState {
	t.Helper()
	ls := seedPoolDistr2SinglePool(t)
	ls.currentEra = era
	ls.currentEpoch = models.Epoch{EraId: era.Id}
	if major != 0 {
		pp := &conway.ConwayProtocolParameters{}
		pp.ProtocolVersion.Major = major
		ls.currentPParams = pp
	}
	ls.publishSnapshotsLocked()
	return ls
}

// seedLiveStakeForRationalTest gives the single pool the live delegation
// GetStakeDistribution and GetStakeDistribution2 reconstruct from, with a
// tip in an epoch of era.
func seedLiveStakeForRationalTest(
	t *testing.T,
	ls *LedgerState,
	era eras.EraDesc,
) {
	t.Helper()
	pool := bytes.Repeat([]byte{0x11}, 28)
	require.NoError(t, seedCreateAccount(
		t, ls.db, t.Context(), nil, &models.Account{
			StakingKey: pool,
			Pool:       pool,
			AddedSlot:  1,
			Active:     true,
		},
	))
	txID := make([]byte, 32)
	copy(txID, pool)
	seedTestStakedOutput(t, ls, txID, 0, pool, 3_000_000)
	require.NoError(t, seedDB(t, ls.db).SetEpoch(
		0, 0, nil, nil, nil, nil, era.Id, 1, 100, nil,
	))
	tipHash := bytes.Repeat([]byte{0xEF}, 32)
	seedBlockAtSlot(t, ls, 1, tipHash)
	require.NoError(t, ls.db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(1, tipHash),
	}, nil))
}

// requireStakeFraction checks a decoded stake fraction is 1/1.
func requireStakeFraction(t *testing.T, fraction *cbor.Rat) {
	t.Helper()
	require.NotNil(t, fraction)
	require.Zero(t, fraction.Cmp(big.NewRat(1, 1)))
}

// TestQueryRationals_TagFollowsLedgerEra drives each affected query through
// the query handler in the eras on either side of Conway and pins the bytes
// of the stake fraction (for GetRewardProvenance, of its two rationals). The
// tag follows the era alone: the protocol parameters in force, readable or
// not, do not change it. Each reply must also decode into the gOuroboros
// client's result type for its query.
func TestQueryRationals_TagFollowsLedgerEra(t *testing.T) {
	t.Parallel()
	const stake = "1a002dc6c0"
	pool := "581c" + strings.Repeat("11", 28)
	vrf := "5820" + strings.Repeat("aa", 32)
	zero := map[string]string{taggedOne: taggedZero, plainOne: plainZero}
	for _, tc := range []struct {
		name  string
		live  bool
		query any
		want  func(ratio string) string
		// wantIn replaces want for a reply whose shape also follows the era.
		wantIn func(ratio string, era eras.EraDesc) string
		decode func(t *testing.T, reply []byte)
	}{
		{
			name: "GetPoolDistr2",
			query: &olocalstatequery.ShelleyPoolDistr2Query{
				Type: olocalstatequery.QueryTypeShelleyPoolDistr2,
			},
			// From Dijkstra each entry also carries the pool's optional BLS
			// key state, [] for this keyless pool.
			wantIn: func(r string, era eras.EraDesc) string {
				if era.Id >= eras.DijkstraEraDesc.Id {
					return "81" + "82" + "a1" + pool + "84" + r + stake + vrf +
						"80" + stake
				}
				return "81" + "82" + "a1" + pool + "83" + r + stake + vrf + stake
			},
			decode: func(t *testing.T, reply []byte) {
				var got olocalstatequery.StakeDistribution2Result
				_, err := cbor.Decode(reply, &got)
				require.NoError(t, err)
				require.Len(t, got.Distribution.Pools, 1)
				for _, entry := range got.Distribution.Pools {
					requireStakeFraction(t, entry.StakeFraction)
				}
			},
		},
		{
			name: "GetPoolDistr",
			query: &olocalstatequery.ShelleyPoolDistrQuery{
				Type: olocalstatequery.QueryTypeShelleyPoolDistr,
			},
			want: func(r string) string {
				return "81" + "a1" + pool + "82" + r + vrf
			},
			decode: func(t *testing.T, reply []byte) {
				var got olocalstatequery.PoolDistrResult
				_, err := cbor.Decode(reply, &got)
				require.NoError(t, err)
				require.Len(t, got.Results, 1)
				for _, entry := range got.Results {
					requireStakeFraction(t, entry.StakeFraction)
				}
			},
		},
		{
			name:  "GetStakeDistribution2",
			live:  true,
			query: &olocalstatequery.ShelleyStakeDistribution2Query{},
			want: func(r string) string {
				return "81" + "82" + "a1" + pool + "83" + r + stake + vrf + stake
			},
			decode: func(t *testing.T, reply []byte) {
				var got olocalstatequery.StakeDistribution2Result
				_, err := cbor.Decode(reply, &got)
				require.NoError(t, err)
				require.Len(t, got.Distribution.Pools, 1)
				for _, entry := range got.Distribution.Pools {
					requireStakeFraction(t, entry.StakeFraction)
				}
			},
		},
		{
			name:  "GetStakeDistribution",
			live:  true,
			query: &olocalstatequery.ShelleyStakeDistributionQuery{},
			want: func(r string) string {
				return "81" + "a1" + pool + "82" + r + vrf
			},
			decode: func(t *testing.T, reply []byte) {
				var got olocalstatequery.StakeDistributionResult
				_, err := cbor.Decode(reply, &got)
				require.NoError(t, err)
				require.Len(t, got.Results, 1)
				for _, entry := range got.Results {
					requireStakeFraction(t, entry.StakeFraction)
				}
			},
		},
		{
			name:  "GetRewardProvenance",
			query: &olocalstatequery.ShelleyRewardProvenanceQuery{},
			want: func(r string) string {
				return rewardProvenanceReply(zero[r])
			},
			decode: func(t *testing.T, reply []byte) {
				var got olocalstatequery.RewardProvenanceResult
				_, err := cbor.Decode(reply, &got)
				require.NoError(t, err)
			},
		},
	} {
		for _, era := range []struct {
			desc  eras.EraDesc
			major uint
			ratio string
		}{
			{eras.AlonzoEraDesc, 5, plainOne},
			{eras.BabbageEraDesc, 7, plainOne},
			{eras.ConwayEraDesc, 9, taggedOne},
			{eras.DijkstraEraDesc, 12, taggedOne},
		} {
			for _, pparams := range []struct {
				name  string
				major uint
			}{
				{"pparams", era.major},
				{"no pparams", 0},
			} {
				name := fmt.Sprintf(
					"%s/%s/%s", tc.name, era.desc.Name, pparams.name,
				)
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					ls := rationalLedger(t, era.desc, pparams.major)
					if tc.live {
						seedLiveStakeForRationalTest(t, ls, era.desc)
					}
					got, err := ls.Query(
						t.Context(),
						shelleyBlockQueryIn(era.desc.Id, tc.query),
						QueryPoint{},
					)
					require.NoError(t, err)
					encoded, err := cbor.Encode(&got)
					require.NoError(t, err)
					want := tc.want
					if tc.wantIn != nil {
						want = func(r string) string { return tc.wantIn(r, era.desc) }
					}
					require.Equal(
						t,
						want(era.ratio),
						hex.EncodeToString(encoded),
					)
					tc.decode(t, encoded)
				})
			}
		}
	}
}

// twoEraLedger is a ledger with a Babbage epoch 0 (slots 0 to 99) and a
// Conway epoch 1 (slots 100 to 199), a block at each slot in blocks, and its
// tip at slot tip.
func twoEraLedger(t *testing.T, blocks map[uint64][]byte, tip uint64) *LedgerState {
	t.Helper()
	ls, db := newDiskTestLedger(t)
	for slot, hash := range blocks {
		seedBlockAtSlot(t, ls, slot, hash)
	}
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(tip, blocks[tip]),
	}, nil))
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nil, nil, nil, nil, eras.BabbageEraDesc.Id, 1, 100, nil,
	))
	require.NoError(t, seedDB(t, db).SetEpoch(
		100, 1, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 100, nil,
	))
	ls.currentEra = eras.ConwayEraDesc
	ls.currentEpoch = models.Epoch{EpochId: 1, EraId: eras.ConwayEraDesc.Id}
	ls.publishSnapshotsLocked()
	return ls
}

// TestQueryRationals_PointFollowsItsEra covers the two paths that do not
// read the tip's era from the published state: a query pinned to a point,
// answered in the era of that point's epoch, and a query through a held
// view, answered in the era of the epoch its tip is in. Neither follows the
// published era, which is Conway in every case.
func TestQueryRationals_PointFollowsItsEra(t *testing.T) {
	t.Parallel()
	babbageHash := bytes.Repeat([]byte{0xB5}, 32)
	conwayHash := bytes.Repeat([]byte{0xC6}, 32)
	blocks := map[uint64][]byte{50: babbageHash, 150: conwayHash}
	provenance := func(era uint) *olocalstatequery.BlockQuery {
		return shelleyBlockQueryIn(
			era, &olocalstatequery.ShelleyRewardProvenanceQuery{},
		)
	}
	for _, tc := range []struct {
		name string
		slot uint64
		era  uint
		zero string
	}{
		{"Babbage", 50, eras.BabbageEraDesc.Id, plainZero},
		{"Conway", 150, eras.ConwayEraDesc.Id, taggedZero},
	} {
		t.Run(tc.name+"/pinned", func(t *testing.T) {
			t.Parallel()
			ls := twoEraLedger(t, blocks, 150)
			got, err := ls.Query(
				t.Context(),
				provenance(tc.era),
				QueryPoint{Slot: tc.slot, Hash: blocks[tc.slot]},
			)
			require.NoError(t, err)
			require.Equal(
				t, rewardProvenanceReply(tc.zero), encodedQueryReply(t, got),
			)
		})
		t.Run(tc.name+"/view", func(t *testing.T) {
			t.Parallel()
			ls := twoEraLedger(
				t, map[uint64][]byte{tc.slot: blocks[tc.slot]}, tc.slot,
			)
			view, err := ls.AcquireQueryView(t.Context(), QueryPoint{})
			require.NoError(t, err)
			defer view.Close()
			got, err := view.Query(t.Context(), provenance(tc.era), 0)
			require.NoError(t, err)
			require.Equal(
				t, rewardProvenanceReply(tc.zero), encodedQueryReply(t, got),
			)
		})
	}
}

// TestQueryRationals_FollowTheCheckedEra covers a handler reached through
// the era check: it encodes in the era the check accepted, carried in the
// query context, and does not read the era again, so a ledger whose era moved
// after the check still answers in the era the query was asked in.
func TestQueryRationals_FollowTheCheckedEra(t *testing.T) {
	t.Parallel()
	ls := rationalLedger(t, eras.ConwayEraDesc, 9)
	ctx := withQueryEra(t.Context(), &eras.BabbageEraDesc)
	got, err := ls.queryShelleyRewardProvenance(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	require.Equal(
		t, rewardProvenanceReply(plainZero), encodedQueryReply(t, got),
	)
}
