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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// requireLedgerMapHead checks the map head at off in wire: cardano-ledger's
// encodeMap writes a definite header for at most 23 entries and an
// indefinite one above that.
func requireLedgerMapHead(t *testing.T, wire []byte, off int, entries int) {
	t.Helper()
	require.Greater(t, len(wire), off)
	if entries > ledgerLengthThreshold {
		require.Equalf(t, byte(0xbf), wire[off],
			"a %d-entry map must have an indefinite header: %x",
			entries, wire[:min(len(wire), off+4)])
		return
	}
	require.Equalf(t, byte(0xa0|entries), wire[off],
		"a %d-entry map must have a definite header: %x",
		entries, wire[:min(len(wire), off+4)])
}

// decodeReplyItem decodes one item of a query reply from its wire bytes. The
// UTxO and pool-keyed maps of a reply are raw CBOR carrying the ledger's map
// header, so a test reads them back as the client does.
func decodeReplyItem[T any](t *testing.T, item any) T {
	t.Helper()
	var ret T
	_, err := cbor.Decode(encodeReply(t, item), &ret)
	require.NoError(t, err)
	return ret
}

func encodeReply(t *testing.T, reply any) []byte {
	t.Helper()
	wire, err := cbor.Encode(reply)
	require.NoError(t, err)
	return wire
}

func newLedgerMapUtxoLedger(
	t *testing.T,
	n int,
) (*LedgerState, lcommon.Address, []ledger.ShelleyTransactionInput) {
	t.Helper()
	db := newTestDB(t)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0xAD}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	txIns := make([]ledger.ShelleyTransactionInput, 0, n)
	for i := range n {
		txID := seedBabbageUtxo(t, db, byte(0x40+i), 0, addr, 1_000_000)
		txIn, err := ledger.NewShelleyTransactionInput(
			hex.EncodeToString(txID), 0,
		)
		require.NoError(t, err)
		txIns = append(txIns, txIn)
	}
	return newPoolDistr2Ledger(t, db), addr, txIns
}

// The UTxO replies are a Map TxIn TxOut, written by the ledger's encodeMap.
func TestUtxoRepliesUseLedgerMapHeader(t *testing.T) {
	t.Parallel()
	for _, n := range []int{ledgerLengthThreshold, ledgerLengthThreshold + 1} {
		ls, addr, txIns := newLedgerMapUtxoLedger(t, n)

		byAddress := &olocalstatequery.ShelleyUtxoByAddressQuery{
			Type:  olocalstatequery.QueryTypeShelleyUtxoByAddress,
			Addrs: []lcommon.Address{addr},
		}
		got, err := ls.Query(t.Context(), shelleyBlockQuery(byAddress), QueryPoint{})
		require.NoError(t, err)
		wire := encodeReply(t, got)
		requireLedgerMapHead(t, wire, 1, n)
		var decoded []map[olocalstatequery.UtxoId]cbor.RawMessage
		_, err = cbor.Decode(wire, &decoded)
		require.NoError(t, err)
		require.Len(t, decoded, 1)
		require.Len(t, decoded[0], n)

		got, err = ls.Query(t.Context(), shelleyBlockQuery(
			&olocalstatequery.ShelleyCborQuery{Query: byAddress},
		), QueryPoint{})
		require.NoError(t, err)
		values, ok := got.([]any)
		require.True(t, ok)
		tag, ok := values[0].(cbor.Tag)
		require.True(t, ok)
		content, ok := tag.Content.([]byte)
		require.True(t, ok)
		requireLedgerMapHead(t, content, 0, n)

		got, err = ls.Query(t.Context(), shelleyBlockQuery(
			&olocalstatequery.ShelleyUtxoByTxinQuery{
				Type:  olocalstatequery.QueryTypeShelleyUtxoByTxin,
				TxIns: txIns,
			},
		), QueryPoint{})
		require.NoError(t, err)
		requireLedgerMapHead(t, encodeReply(t, got), 1, n)

		got, err = ls.Query(t.Context(), utxoWholeQuery(), QueryPoint{})
		require.NoError(t, err)
		requireLedgerMapHead(t, encodeReply(t, got), 1, n)
		require.Len(t, requireUtxoWholeMap(t, got), n)
	}
}

// GetUTxOWhole re-encodes an output whose multi-asset map needs the ledger's
// indefinite header rather than returning the definite-length bytes stored
// from the transaction.
func TestUtxoWholeReencodesLargeAssetMaps(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	addr := append([]byte{0x60}, bytes.Repeat([]byte{0xAE}, 28)...)
	assets := map[any]any{}
	for i := range ledgerLengthThreshold + 1 {
		assets[cbor.NewByteString([]byte{byte(i)})] = uint64(1)
	}
	stored, err := cbor.Encode(map[uint]any{
		0: addr,
		1: []any{uint64(2_000_000), map[any]any{
			cbor.NewByteString(bytes.Repeat([]byte{0x01}, 28)): assets,
		}},
	})
	require.NoError(t, err)
	assetHead := bytes.Repeat([]byte{0x01}, 28)
	assetHead = append(assetHead, 0xb8, byte(ledgerLengthThreshold+1))
	require.True(t, bytes.Contains(stored, assetHead),
		"the stored output must carry a definite asset map")
	fxSeedOutput(t, db, bytes.Repeat([]byte{0x51}, 32), 0, 100, stored)
	ls := newPoolDistr2Ledger(t, db)

	got, err := ls.Query(t.Context(), utxoWholeQuery(), QueryPoint{})
	require.NoError(t, err)
	wire := encodeReply(t, got)
	indefinite := append(bytes.Repeat([]byte{0x01}, 28), 0xbf)
	require.Truef(t, bytes.Contains(wire, indefinite),
		"the asset map must have an indefinite header: %x", wire)
	require.False(t, bytes.Contains(wire, assetHead))
}

func poolHashes(n int) [][]byte {
	ret := make([][]byte, 0, n)
	for i := range n {
		ret = append(ret, repeatedBytes(28, byte(0x30+i)))
	}
	return ret
}

// GetPoolDistr2 and GetPoolDistr answer from the mark snapshot.
func TestPoolDistrRepliesUseLedgerMapHeader(t *testing.T) {
	t.Parallel()
	n := ledgerLengthThreshold + 1
	db := newTestDB(t)
	for _, pool := range poolHashes(n) {
		seedPoolDistr2Fixture(t, db, pool, repeatedBytes(32, 0xAA), 1_000, 0)
	}
	ls := newPoolDistr2Ledger(t, db)

	got, err := ls.Query(t.Context(), poolDistr2Query(), QueryPoint{})
	require.NoError(t, err)
	requireLedgerMapHead(t, encodeReply(t, got), 2, n)
	require.Len(t, decodePoolDistr2Result(t, got).Pools, n)

	got, err = ls.Query(t.Context(), poolDistrQuery(), QueryPoint{})
	require.NoError(t, err)
	requireLedgerMapHead(t, encodeReply(t, got), 1, n)
	require.Len(t, decodePoolDistrResult(t, got).Results, n)
}

// GetStakeDistribution2 and GetStakeDistribution answer from the live
// reconstruction.
func TestStakeDistributionRepliesUseLedgerMapHeader(t *testing.T) {
	t.Parallel()
	n := ledgerLengthThreshold + 1
	db := fxOpenDB(t)
	ls := newPoolDistr2Ledger(t, db)
	for _, pool := range poolHashes(n) {
		seedLiveStakeFixture(t, db, pool, repeatedBytes(32, 0xAA), 1_000, 1)
		seedTestStakedOutput(
			t, ls, append(bytes.Clone(pool), 0, 0, 0, 0), 0, pool, 1_000,
		)
	}
	seedLiveTip(t, ls)

	got, err := ls.Query(t.Context(), stakeDistribution2Query(), QueryPoint{})
	require.NoError(t, err)
	requireLedgerMapHead(t, encodeReply(t, got), 2, n)

	got, err = ls.Query(t.Context(), stakeDistributionQuery(), QueryPoint{})
	require.NoError(t, err)
	requireLedgerMapHead(t, encodeReply(t, got), 1, n)
	require.Len(t, decodeStakeDistributionResult(t, got).Results, n)
}

// GetStakePoolParams and GetPoolState are keyed by pool id.
func TestPoolParamsRepliesUseLedgerMapHeader(t *testing.T) {
	t.Parallel()
	n := ledgerLengthThreshold + 1
	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	ls.config.CardanoNodeConfig = newTestEraHistoryCfg(t)
	setStakePoolParamsLiveState(ls, 0, 0, 10)
	pools := poolHashes(n)
	for _, pool := range pools {
		seedStakePoolParamsPool(t, ls, pool, 0)
	}

	got, err := ls.Query(t.Context(), stakePoolParamsQuery(pools...), QueryPoint{})
	require.NoError(t, err)
	requireLedgerMapHead(t, encodeReply(t, got), 1, n)

	ls = newStakePoolStateLedger(t)
	placeStakePoolStateTip(t, ls, 160)
	for _, pool := range pools {
		seedStakePoolParamsRegistration(t, ls, pool, 0, 6, 7)
	}
	got, err = ls.Query(t.Context(), poolStateQuery(pools), QueryPoint{})
	require.NoError(t, err)
	wire := encodeReply(t, got)
	requireLedgerMapHead(t, wire, 2, n)
	var wrapped []olocalstatequery.PoolStateResult
	_, err = cbor.Decode(wire, &wrapped)
	require.NoError(t, err)
	require.Len(t, wrapped, 1)
	require.Len(t, wrapped[0].PState, n)
}

// GetStakeSnapshots carries a pool-keyed map before its three totals.
func TestStakeSnapshotsReplyUsesLedgerMapHeader(t *testing.T) {
	t.Parallel()
	n := ledgerLengthThreshold + 1
	db := fxOpenDB(t)
	snapshots := make([]*models.PoolStakeSnapshot, 0, n)
	for _, pool := range poolHashes(n) {
		snapshots = append(snapshots,
			markSnapshot(t, 2, hex.EncodeToString(pool), oneTrillion))
	}
	require.NoError(t, seedDB(t, db).SavePoolStakeSnapshots(snapshots, nil))
	require.NoError(t, seedDB(t, db).SaveEpochSummary(
		epochSummary(2, twoTrillion), nil,
	))
	ls := &LedgerState{db: db, currentEra: eras.ConwayEraDesc}
	fxAttachLedgerDB(t, ls)
	ls.consensus.Store(&consensusSnapshot{
		currentEpoch: models.Epoch{EpochId: 2},
		currentEra:   eras.ConwayEraDesc,
	})

	inner := serialisedInner(t, ls, ssQueryAllPoolsHex)
	requireLedgerMapHead(t, inner, 1, n)
	var decoded olocalstatequery.StakeSnapshotsResult
	_, err := cbor.Decode(inner, &decoded)
	require.NoError(t, err)
	require.Len(t, decoded.PoolSnapshots, n)

	got, err := ls.Query(t.Context(), shelleyBlockQuery(
		&olocalstatequery.ShelleyStakeSnapshotsQuery{
			Type: olocalstatequery.QueryTypeShelleyStakeSnapshots,
		},
	), QueryPoint{})
	require.NoError(t, err)
	requireLedgerMapHead(t, encodeReply(t, got), 2, n)
}

type rewardInfoPoolsRaw struct {
	cbor.StructAsArray
	Params cbor.RawMessage
	Pools  cbor.RawMessage
}

// GetRewardInfoPools carries a pool-keyed map after its reward parameters,
// direct and inside GetCBOR.
func TestRewardInfoPoolsReplyUsesLedgerMapHeader(t *testing.T) {
	t.Parallel()
	f := newNonMyopicFixture(t, true)
	n := ledgerLengthThreshold + 1
	for _, pool := range poolHashes(n - 2) {
		seedLiveStakeFixtureWithPledge(
			t, f.db, pool, repeatedBytes(32, 0xCC), 1_000_000, 1, 0, 0,
		)
	}

	got, err := f.ls.Query(t.Context(), rewardInfoPoolsQuery(), QueryPoint{})
	require.NoError(t, err)
	var direct []rewardInfoPoolsRaw
	_, err = cbor.Decode(encodeReply(t, got), &direct)
	require.NoError(t, err)
	require.Len(t, direct, 1)
	requireLedgerMapHead(t, direct[0].Pools, 0, n)
	require.Len(t, decodeRewardInfoPools(t, got).Pools, n)

	got, err = f.ls.Query(t.Context(), shelleyBlockQuery(
		&olocalstatequery.ShelleyCborQuery{
			Query: &olocalstatequery.ShelleyRewardInfoPoolsQuery{},
		},
	), QueryPoint{})
	require.NoError(t, err)
	values, ok := got.([]any)
	require.True(t, ok)
	tag, ok := values[0].(cbor.Tag)
	require.True(t, ok)
	content, ok := tag.Content.([]byte)
	require.True(t, ok)
	var bare rewardInfoPoolsRaw
	_, err = cbor.Decode(content, &bare)
	require.NoError(t, err)
	requireLedgerMapHead(t, bare.Pools, 0, n)
}

// The Leios prototype's GetStakePoolState is keyed by pool id.
func TestStakePoolStateReplyUsesLedgerMapHeader(t *testing.T) {
	t.Parallel()
	n := ledgerLengthThreshold + 1
	ls := newStakePoolStateLedger(t)
	for _, pool := range poolHashes(n) {
		seedStakePoolParamsPool(t, ls, pool, 0)
	}
	got, err := ls.Query(
		t.Context(), stakePoolStateQuery(false, nil), QueryPoint{},
	)
	require.NoError(t, err)
	requireLedgerMapHead(t, encodeReply(t, got), 1, n)
	require.Len(t, runStakePoolState(t, ls, stakePoolStateQuery(false, nil)), n)
}
