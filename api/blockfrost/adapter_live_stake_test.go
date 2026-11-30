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

package blockfrost

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// liveStakeFixture is an adapter whose IndexerDB holds two active pools with
// delegators that carry UTxO stake, folded rewards and pending reward credits,
// plus stake the network total must leave out.
type liveStakeFixture struct {
	adapter *NodeAdapter
	raw     *sql.DB
	db      *database.Database
	pools   [][]byte
	// stakingKeys are the counted delegators' stake credentials.
	stakingKeys [][]byte
	// want is the network live stake the fixture holds.
	want uint64
}

func newLiveStakeFixture(t *testing.T) liveStakeFixture {
	t.Helper()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	adapter, raw, db := newDBBackedAdapter(t, nodeConfig)
	seedEpochs(t, adapter, raw, 0, 1)
	setChainTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(500, fill32(0x90)),
		BlockNumber: 5,
	})
	adapter.ledgerState.SetCurrentPParamsForTesting(
		&conway.ConwayProtocolParameters{NOpt: 500},
	)
	_, err = raw.Exec(
		"INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot) VALUES (5, 100)",
	)
	require.NoError(t, err)

	fx := liveStakeFixture{adapter: adapter, raw: raw, db: db}
	for i, b := range []byte{0x91, 0x92} {
		pool := bytes.Repeat([]byte{b}, lcommon.Blake2b224Size)
		rewardAccount := bytes.Repeat([]byte{b + 0x10}, lcommon.Blake2b224Size)
		require.NoError(t, db.Metadata().ImportPool(
			&models.Pool{
				PoolKeyHash:   pool,
				VrfKeyHash:    fill32(b + 0x20),
				RewardAccount: rewardAccount,
			},
			&models.PoolRegistration{
				PoolKeyHash:   pool,
				VrfKeyHash:    fill32(b + 0x20),
				RewardAccount: rewardAccount,
				AddedSlot:     10,
			},
			nil,
		))
		require.NoError(t, db.Metadata().SavePoolStakeSnapshot(
			&models.PoolStakeSnapshot{
				Epoch: 0, SnapshotType: "mark", PoolKeyHash: pool,
				TotalStake: types.Uint64(1_000_000 * (i + 1)),
			},
			nil,
		))
		fx.pools = append(fx.pools, pool)
	}
	// An unregistered pool: its delegators hold live stake, but not stake
	// of an active pool.
	unregistered := bytes.Repeat([]byte{0x93}, lcommon.Blake2b224Size)

	delegator := func(
		stakeByte byte,
		pool []byte,
		active bool,
		utxo, folded, pending uint64,
	) []byte {
		addr, _, stakingKey := testKeyAddress(t, stakeByte+0x40, stakeByte)
		seedAddressOutput(
			t, raw, db, addr, fill32(stakeByte+0x60), 10, utxo, nil, nil,
		)
		require.NoError(t, db.CreateAccount(
			context.Background(), nil, &models.Account{
				StakingKey: stakingKey,
				Pool:       pool,
				Active:     active,
				Reward:     types.Uint64(folded),
				AddedSlot:  1,
			},
		))
		if pending > 0 {
			require.NoError(t, db.Metadata().SaveRewardAccountOutputs(
				[]*models.RewardAccountOutput{{
					Epoch:       5,
					StakingKey:  stakingKey,
					PoolKeyHash: pool,
					RewardType:  "member",
					Amount:      types.Uint64(pending),
					Spendable:   true,
				}},
				nil,
			))
		}
		return stakingKey
	}
	fx.stakingKeys = [][]byte{
		delegator(0xa1, fx.pools[0], true, 3_000_000, 7_000_000, 2_000_000),
		delegator(0xa2, fx.pools[0], true, 5_000_000, 0, 0),
		delegator(0xa3, fx.pools[1], true, 11_000_000, 13_000_000, 0),
		// Delegated stake with no UTxO, only rewards.
		delegator(0xa4, fx.pools[1], true, 0, 17_000_000, 1_000_000),
	}
	fx.want = 3_000_000 + 7_000_000 + 2_000_000 +
		5_000_000 +
		11_000_000 + 13_000_000 +
		17_000_000 + 1_000_000
	// Left out of the total: a deregistered account, and an account
	// delegated to a pool that is not registered.
	delegator(0xa5, fx.pools[0], false, 19_000_000, 23_000_000, 0)
	delegator(0xa6, unregistered, true, 29_000_000, 31_000_000, 0)
	return fx
}

func (fx liveStakeFixture) networkLiveStake(t *testing.T) string {
	t.Helper()
	network, err := fx.adapter.Network(t.Context())
	require.NoError(t, err)
	return network.Stake.Live
}

// setReward writes key's folded reward balance, as an applied block that
// credits or withdraws rewards does.
func (fx liveStakeFixture) setReward(t *testing.T, key []byte, reward uint64) {
	t.Helper()
	_, err := fx.raw.Exec(
		"UPDATE account SET reward = ? WHERE staking_key = ?",
		strconv.FormatUint(reward, 10), key,
	)
	require.NoError(t, err)
}

// TestNodeAdapterNetworkLiveStakeMatchesPools requires the network live
// stake to be the sum of every active pool's live stake, UTxO stake plus
// folded and pending rewards, and to equal the UTxO scan the store falls
// back to when the maintained per-credential aggregate is incomplete.
func TestNodeAdapterNetworkLiveStakeMatchesPools(t *testing.T) {
	t.Parallel()
	fx := newLiveStakeFixture(t)

	want := strconv.FormatUint(fx.want, 10)
	require.Equal(t, want, fx.networkLiveStake(t))
	var pools uint64
	for _, pool := range fx.pools {
		detail, err := fx.adapter.PoolDetail(
			t.Context(), hex.EncodeToString(pool),
		)
		require.NoError(t, err)
		stake, err := strconv.ParseUint(detail.LiveStake, 10, 64)
		require.NoError(t, err)
		pools += stake
		require.InDelta(
			t, float64(stake)/float64(fx.want), detail.LiveSize, 1e-12,
		)
	}
	require.Equal(t, fx.want, pools)

	// Removing one credential's aggregate row makes the store sum the UTxO
	// table instead. A new tip makes the adapter read the total again.
	_, err := fx.raw.Exec(
		"DELETE FROM reward_live_stake WHERE staking_key = ?",
		fx.stakingKeys[0],
	)
	require.NoError(t, err)
	setIndexerTip(t, fx.adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(600, fill32(0x94)),
		BlockNumber: 6,
	})
	require.Equal(t, want, fx.networkLiveStake(t))
}

// TestNodeAdapterNetworkLiveStakeFollowsTip requires the network live stake
// to be summed once per IndexerDB tip and recomputed whenever the tip moves:
// a block applied, a block on another fork at the same slot, and a rollback
// to an earlier block.
func TestNodeAdapterNetworkLiveStakeFollowsTip(t *testing.T) {
	t.Parallel()
	fx := newLiveStakeFixture(t)
	key := fx.stakingKeys[1]
	tipA := ochainsync.Tip{
		Point:       ocommon.NewPoint(500, fill32(0x90)),
		BlockNumber: 5,
	}
	atA := strconv.FormatUint(fx.want, 10)
	require.Equal(t, atA, fx.networkLiveStake(t))

	// The IndexerDB writer moves its tip in the transaction that changes
	// its rows, so rows that change under an unmoved tip stand in for a
	// second request at the same tip: it must be served the total already
	// summed, not sum every delegator again.
	fx.setReward(t, key, 1_000)
	require.Equal(
		t, atA, fx.networkLiveStake(t),
		"a second request at one tip must not re-sum the network live stake",
	)
	detail, err := fx.adapter.PoolDetail(
		t.Context(), hex.EncodeToString(fx.pools[0]),
	)
	require.NoError(t, err)
	poolStake, err := strconv.ParseUint(detail.LiveStake, 10, 64)
	require.NoError(t, err)
	require.InDelta(
		t, float64(poolStake)/float64(fx.want), detail.LiveSize, 1e-12,
		"pool detail divides by the total cached for the tip",
	)

	// A block applies.
	setIndexerTip(t, fx.adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(600, fill32(0x95)),
		BlockNumber: 6,
	})
	require.Equal(
		t, strconv.FormatUint(fx.want+1_000, 10), fx.networkLiveStake(t),
	)

	// The block is replaced by one on another fork at the same slot.
	fx.setReward(t, key, 2_000)
	setIndexerTip(t, fx.adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(600, fill32(0x96)),
		BlockNumber: 6,
	})
	require.Equal(
		t, strconv.FormatUint(fx.want+2_000, 10), fx.networkLiveStake(t),
	)

	// That block rolls back too: the rows and the tip return to tipA.
	fx.setReward(t, key, 0)
	setIndexerTip(t, fx.adapter, tipA)
	require.Equal(t, atA, fx.networkLiveStake(t))
}
