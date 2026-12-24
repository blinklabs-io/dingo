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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seedPeerStakePool registers a pool advertising one IPv4 relay on port,
// gives it a pool-distribution snapshot row when markDelegators is non-zero
// or markStake is set, and gives it a live delegator holding liveStake when
// liveStake is non-zero.
func seedPeerStakePool(
	t *testing.T,
	db *database.Database,
	id byte,
	port uint,
	markStake, markDelegators, liveStake uint64,
	withSnapshotRow bool,
) lcommon.PoolKeyHash {
	t.Helper()
	OpenLiveSetForTest(t, db)
	raw := repeatedBytes(28, id)
	pkh := lcommon.PoolKeyHash(lcommon.NewBlake2b224(raw))
	vrf := repeatedBytes(32, id)
	stakingKey := bytes.Clone(raw)
	require.NoError(t, fxImportPool(t, db, t.Context(), nil,
		&models.Pool{PoolKeyHash: pkh.Bytes(), VrfKeyHash: vrf},
		&models.PoolRegistration{
			PoolKeyHash: pkh.Bytes(),
			VrfKeyHash:  vrf,
			AddedSlot:   1,
			Pledge:      dbtypes.Uint64(1),
			Cost:        dbtypes.Uint64(1),
			Owners:      []models.PoolRegistrationOwner{{KeyHash: stakingKey}},
			Relays:      []models.PoolRegistrationRelay{ipv4Relay("10.0.0.1", port)},
		},
	))
	if withSnapshotRow {
		require.NoError(t, fxSeedSnapshot(t, db, &models.PoolStakeSnapshot{
			Epoch:          0,
			SnapshotType:   snapshotTypeMark,
			PoolKeyHash:    pkh.Bytes(),
			TotalStake:     dbtypes.Uint64(markStake),
			DelegatorCount: markDelegators,
			CapturedSlot:   1,
		}))
	}
	if liveStake > 0 {
		require.NoError(t, seedCreateAccount(t, db, t.Context(), nil, &models.Account{
			StakingKey: stakingKey,
			Pool:       pkh.Bytes(),
			AddedSlot:  1,
			Active:     true,
		}))
		address, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyKey,
			lcommon.AddressNetworkTestnet,
			bytes.Repeat([]byte{0x33}, lcommon.AddressHashSize),
			stakingKey,
		)
		require.NoError(t, err)
		encoded, err := cbor.Encode(&babbage.BabbageTransactionOutput{
			OutputAddress: address,
			OutputAmount:  mary.MaryTransactionOutputValue{Amount: liveStake},
		})
		require.NoError(t, err)
		fxSeedOutput(t, db, repeatedBytes(32, id), 0, 1, encoded)
	}
	return pkh
}

// newPeerStakeLedger seeds pools whose pool-distribution stake and live
// stake disagree, all advertising a relay: A has 1_000_000 in the snapshot
// and 3_000_000 live, B 1_000_000 in both, C was first delegated after the
// snapshot (2_000_000 live, no row), and D has a snapshot row with no
// delegators. Each pool's relay port names it.
func newPeerStakeLedger(t *testing.T) (*LedgerState, *database.Database) {
	t.Helper()
	db := newTestDB(t)
	seedPeerStakePool(t, db, 0xA1, 3001, 1_000_000, 1, 3_000_000, true)
	seedPeerStakePool(t, db, 0xB2, 3002, 1_000_000, 1, 1_000_000, true)
	seedPeerStakePool(t, db, 0xC3, 3003, 0, 0, 2_000_000, false)
	seedPeerStakePool(t, db, 0xD4, 3004, 0, 0, 0, true)
	ls := newPoolDistr2Ledger(t, db)
	seedEpochs(t, ls, map[uint64]uint64{0: 0})
	tipHash := bytes.Repeat([]byte{0xEF}, 32)
	seedBlockAtSlot(t, ls, 1, tipHash)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(1, tipHash),
	}, nil))
	return ls, db
}

func peerSnapshotPorts(
	t *testing.T,
	snapshot olocalstatequery.LedgerPeerSnapshotResult,
) map[uint16]string {
	t.Helper()
	out := make(map[uint16]string, len(snapshot.Pools))
	for _, pool := range snapshot.Pools {
		require.Len(t, pool.Detail.Relays, 1)
		require.NotNil(t, pool.Detail.Relays[0].Port)
		out[*pool.Detail.Relays[0].Port] = pool.Detail.PoolStake.String()
	}
	return out
}

// TestQueryLedgerPeerSnapshotWeighsByPoolDistribution pins the snapshot to
// the reference node's ledger peers, which come from the ledger's pool
// distribution (the one GetPoolDistr2 reports) rather than live stake: a
// pool's share is its snapshot stake over the snapshot total, and a pool
// missing from the distribution, whether first delegated after the snapshot
// or never delegated, is not a ledger peer.
func TestQueryLedgerPeerSnapshotWeighsByPoolDistribution(t *testing.T) {
	t.Parallel()
	ls, _ := newPeerStakeLedger(t)

	for _, kind := range []olocalstatequery.LedgerPeerKind{
		olocalstatequery.LedgerPeerKindAll,
		olocalstatequery.LedgerPeerKindBig,
	} {
		result, err := ls.Query(t.Context(), &olocalstatequery.BlockQuery{
			Query: &olocalstatequery.ShelleyQuery{
				Era: testQueryEra,
				Query: &olocalstatequery.ShelleyGetLedgerPeerSnapshotQuery{
					Type:     olocalstatequery.QueryTypeShelleyGetLedgerPeerSnapshot,
					PeerKind: kind,
				},
			},
		}, QueryPoint{})
		require.NoError(t, err)
		snapshot, ok := result.(olocalstatequery.LedgerPeerSnapshotResult)
		require.True(t, ok)
		assert.Equal(
			t,
			map[uint16]string{3001: "1/2", 3002: "1/2"},
			peerSnapshotPorts(t, snapshot),
			"peer kind %d",
			kind,
		)
	}
}

// TestPoolRelayProviderWeighsByPoolDistribution pins Dingo's own ledger peer
// selection to the same pool distribution: the reference node samples ledger
// peers by the stake GetLedgerPeerSnapshot reports, and only from the pools it
// reports.
func TestPoolRelayProviderWeighsByPoolDistribution(t *testing.T) {
	t.Parallel()
	ls, db := newPeerStakeLedger(t)
	provider, err := NewPoolRelayProvider(ls, db, nil)
	require.NoError(t, err)

	relays, err := provider.GetPoolRelays(t.Context())
	require.NoError(t, err)
	require.Len(t, relays, 2)
	stakeByPort := make(map[uint]uint64, len(relays))
	for _, relay := range relays {
		assert.True(t, relay.StakeKnown, "port %d", relay.Port)
		stakeByPort[relay.Port] = relay.Stake
	}
	assert.Equal(t, map[uint]uint64{
		3001: 1_000_000,
		3002: 1_000_000,
	}, stakeByPort)
}

// TestLedgerPeerPoolStakeReadsSnapshotEpochFromTxn covers a published epoch
// cache that no longer matches the epoch rows a read transaction sees, as
// after a rollback republishes it while a query view is open. The snapshot
// epoch must follow the transaction's rows: here they run contiguously to
// epoch 3, so the set snapshot is mark 2, while the stale cache jumps from
// epoch 0 to 3 and would name mark 0.
func TestLedgerPeerPoolStakeReadsSnapshotEpochFromTxn(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	stale := seedPeerStakePool(t, db, 0xB2, 3002, 1_000_000, 1, 0, true)
	current := seedPeerStakePool(t, db, 0xA1, 3001, 0, 0, 0, false)
	require.NoError(t, fxSeedSnapshot(t, db, &models.PoolStakeSnapshot{
		Epoch:          2,
		SnapshotType:   snapshotTypeMark,
		PoolKeyHash:    current.Bytes(),
		TotalStake:     dbtypes.Uint64(5_000_000),
		DelegatorCount: 1,
		CapturedSlot:   200,
	}))
	ls := newPoolDistr2Ledger(t, db)
	seedEpochs(t, ls, map[uint64]uint64{0: 0, 100: 1, 200: 2, 300: 3})
	tipHash := bytes.Repeat([]byte{0xEF}, 32)
	seedBlockAtSlot(t, ls, 301, tipHash)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(301, tipHash),
	}, nil))
	ls.consensus.Store(&consensusSnapshot{
		epochCache: []models.Epoch{
			{EpochId: 0, StartSlot: 0, LengthInSlots: 100, EraId: eras.ConwayEraDesc.Id},
			{EpochId: 3, StartSlot: 300, LengthInSlots: 100, EraId: eras.ConwayEraDesc.Id},
		},
	})

	txn, release := ls.readTxn(t.Context(), nil)
	defer release()
	stake, err := ls.ledgerPeerPoolStake(txn, QueryPoint{})
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{
		string(current.Bytes()): 5_000_000,
	}, stake)
	require.NotContains(t, stake, string(stale.Bytes()))
}
