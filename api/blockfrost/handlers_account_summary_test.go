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
	"encoding/hex"
	"math"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

type blockingAccountNode struct {
	*mockNode
	entered chan struct{}
	release chan struct{}
}

func (n *blockingAccountNode) Account(
	ctx context.Context,
	_ string,
) (AccountInfo, error) {
	n.entered <- struct{}{}
	select {
	case <-n.release:
		return AccountInfo{StakeAddress: "stake_test1"}, nil
	case <-ctx.Done():
		return AccountInfo{}, ctx.Err()
	}
}

func newBlockingAccountNode() *blockingAccountNode {
	return &blockingAccountNode{
		mockNode: &mockNode{},
		entered:  make(chan struct{}, 8),
		release:  make(chan struct{}),
	}
}

func TestHandleAccountCancelledRequestWritesNothing(t *testing.T) {
	t.Parallel()
	node := newBlockingAccountNode()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(node.release) }) }
	defer release()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		newTestBlockfrost(node).handler().ServeHTTP(
			w, addressSummaryRequest(ctx, "/api/v0/accounts/stake_test1"),
		)
		done <- w
	}()
	testutil.RequireReceive(
		t, node.entered, 5*time.Second, "request reached node",
	)
	cancel()
	w := testutil.RequireReceive(
		t, done, 5*time.Second, "handler returns once the client cancels",
	)
	require.Equal(t, 0, w.Body.Len())
}

func TestNodeAdapterAccountHonorsContext(t *testing.T) {
	t.Parallel()
	adapter, _, db := newDBBackedAdapter(t)
	stakingKey := bytes.Repeat([]byte{0x09}, 28)
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			StakingKey: stakingKey,
		}),
	)
	address := newRewardHistoryStakeAddress(t, stakingKey)

	_, err := adapter.Account(context.Background(), address)
	require.NoError(t, err, "control: live context succeeds")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = adapter.Account(ctx, address)
	require.ErrorIs(t, err, context.Canceled)
}

type blockingAssociatedAddressesNode struct {
	*mockNode
	entered chan struct{}
	release chan struct{}
}

func (n *blockingAssociatedAddressesNode) AccountAssociatedAddresses(
	ctx context.Context,
	_ string,
	_ PaginationParams,
) ([]AccountAssociatedAddressInfo, int, error) {
	n.entered <- struct{}{}
	select {
	case <-n.release:
		return nil, 0, nil
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
}

// TestNodeAdapterAccountBalanceIncludesRewards requires controlled_amount to
// be the account's live UTxO stake plus its unwithdrawn reward balance, the
// balance withdrawable_amount reports.
func TestNodeAdapterAccountBalanceIncludesRewards(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, stakingKey := testKeyAddress(t, 0x91, 0x92)
	seedAddressOutput(t, raw, db, addr, fill32(0x93), 10, 3_000_000, nil, nil)
	require.NoError(t, db.CreateAccount(context.Background(), nil, &models.Account{
		StakingKey: stakingKey,
		Reward:     types.Uint64(7_000_000),
	}))

	got, err := adapter.Account(
		context.Background(), newRewardHistoryStakeAddress(t, stakingKey),
	)
	require.NoError(t, err)
	require.Equal(t, "7000000", got.WithdrawableAmount)
	require.Equal(t, "10000000", got.ControlledAmount)
}

// TestNodeAdapterAccountRewardsSumIsLifetimeTotal requires rewards_sum to be
// every reward credited to the account, withdrawn or not: the withdrawals
// already taken plus the balance still withdrawable. MIR credits sit in that
// balance and stay counted, as Blockfrost counts instant rewards in
// rewards_sum while also reporting them in reserves_sum and treasury_sum.
func TestNodeAdapterAccountRewardsSumIsLifetimeTotal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		key          byte
		withdrawals  []uint64
		reservesMIR  string
		treasuryMIR  string
		want         string
		wantSum      string
		wantReserves string
		wantTreasury string
		wantErr      string
	}{
		{
			name: "withdrawn", key: 0x94,
			withdrawals: []uint64{1_500_000, 2_500_000},
			want:        "11000000", wantSum: "4000000",
			wantReserves: "0", wantTreasury: "0",
		},
		{
			name: "never withdrawn", key: 0x95,
			want: "7000000", wantSum: "0",
			wantReserves: "0", wantTreasury: "0",
		},
		{
			name: "MIR credits", key: 0x96,
			withdrawals: []uint64{1_500_000},
			reservesMIR: "2000000", treasuryMIR: "1000000",
			want: "8500000", wantSum: "1500000",
			wantReserves: "2000000", wantTreasury: "1000000",
		},
		{
			name: "overflow", key: 0x97,
			withdrawals: []uint64{math.MaxUint64 - 1_000_000},
			wantErr:     "account rewards sum",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newDBBackedAdapter(t)
			stakingKey := bytes.Repeat([]byte{tc.key}, 28)
			require.NoError(t, db.CreateAccount(
				context.Background(), nil, &models.Account{
					StakingKey: stakingKey,
					Reward:     types.Uint64(7_000_000),
				},
			))
			for i, amount := range tc.withdrawals {
				_, err := raw.Exec(`
INSERT INTO account_reward_delta (
    staking_key, credential_tag, tx_hash, amount, added_slot, withdrawal
) VALUES (?, 0, ?, ?, 10, TRUE)`,
					stakingKey, bytes.Repeat([]byte{byte(i + 1)}, 32),
					strconv.FormatUint(amount, 10),
				)
				require.NoError(t, err)
			}
			for pot, amount := range []string{tc.reservesMIR, tc.treasuryMIR} {
				if amount == "" {
					continue
				}
				res, err := raw.Exec(`
INSERT INTO move_instantaneous_rewards (
    pot, certificate_id, added_slot, other_pot
) VALUES (?, 0, 10, '0')`, pot)
				require.NoError(t, err)
				mirID, err := res.LastInsertId()
				require.NoError(t, err)
				_, err = raw.Exec(`
INSERT INTO move_instantaneous_rewards_reward (
    credential, credential_tag, amount, mir_id
) VALUES (?, 0, ?, ?)`, stakingKey, amount, mirID)
				require.NoError(t, err)
			}

			got, err := adapter.Account(
				context.Background(),
				newRewardHistoryStakeAddress(t, stakingKey),
			)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "7000000", got.WithdrawableAmount)
			require.Equal(t, tc.wantSum, got.WithdrawalsSum)
			require.Equal(t, tc.wantReserves, got.ReservesSum)
			require.Equal(t, tc.wantTreasury, got.TreasurySum)
			require.Equal(t, tc.want, got.RewardsSum,
				"rewards_sum must equal withdrawals_sum + withdrawable_amount")
		})
	}
}

// TestNodeAdapterLiveStakeIncludesRewards requires every Blockfrost live-stake
// figure (the /network total, pool detail live_stake and live_size, and
// /pools/extended live_stake) to be the delegators' UTxO stake plus their
// reward balances, folded and pending alike.
func TestNodeAdapterLiveStakeIncludesRewards(t *testing.T) {
	t.Parallel()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	var counted *poolStakeReadCountingStore
	adapter, raw, db := newDBBackedAdapterWithIndexer(
		t,
		dbtest.IndexerOptions{
			WrapMetadata: func(
				store metadata.MetadataStore,
			) metadata.MetadataStore {
				counted = &poolStakeReadCountingStore{MetadataStore: store}
				return counted
			},
		},
		nodeConfig,
	)
	seedEpochs(t, adapter, raw, 0, 1)
	startConwayLedgerAtTip(t, adapter, 500, 5)

	pool := bytes.Repeat([]byte{0x81}, lcommon.Blake2b224Size)
	require.NoError(t, db.Metadata().ImportPool(
		&models.Pool{
			PoolKeyHash:   pool,
			VrfKeyHash:    fill32(0x82),
			RewardAccount: bytes.Repeat([]byte{0x83}, lcommon.Blake2b224Size),
		},
		&models.PoolRegistration{
			PoolKeyHash:   pool,
			VrfKeyHash:    fill32(0x82),
			RewardAccount: bytes.Repeat([]byte{0x83}, lcommon.Blake2b224Size),
			AddedSlot:     10,
		},
		nil,
	))
	require.NoError(t, db.Metadata().SavePoolStakeSnapshot(
		&models.PoolStakeSnapshot{
			Epoch: 0, SnapshotType: "mark", PoolKeyHash: pool,
			TotalStake: types.Uint64(1_000_000),
		},
		nil,
	))

	const utxoStake, folded, pending = 3_000_000, 7_000_000, 2_000_000
	addr, _, stakingKey := testKeyAddress(t, 0x84, 0x85)
	seedAddressOutput(t, raw, db, addr, fill32(0x86), 10, utxoStake, nil, nil)
	require.NoError(t, db.CreateAccount(context.Background(), nil, &models.Account{
		StakingKey: stakingKey,
		Pool:       pool,
		DrepType:   models.DrepTypeAlwaysAbstain,
		Active:     true,
		Reward:     types.Uint64(folded),
		AddedSlot:  1,
	}))
	_, err = raw.Exec(
		"INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot) VALUES (5, 100)",
	)
	require.NoError(t, err)
	require.NoError(t, db.Metadata().SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{{
			Epoch:       5,
			StakingKey:  stakingKey,
			PoolKeyHash: pool,
			RewardType:  "member",
			Amount:      pending,
			Spendable:   true,
		}},
		nil,
	))
	const want = utxoStake + folded + pending

	network, err := adapter.Network(context.Background())
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(want), network.Stake.Live)

	poolID := hex.EncodeToString(pool)
	detail, err := adapter.PoolDetail(context.Background(), poolID)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(want), detail.LiveStake)
	// The pool holds all the live stake, so a network total that left out
	// the rewards would put live_size above 1.
	require.InDelta(t, 1.0, detail.LiveSize, 1e-9)

	pools, _, err := adapter.PoolsExtended(
		context.Background(), PaginationParams{Count: 10, Page: 1},
	)
	require.NoError(t, err)
	require.Len(t, pools, 1)
	require.Equal(t, strconv.Itoa(want), pools[0].LiveStake)
	page := PaginationParams{Count: 10, Page: 1}
	t.Run("pool delegators", func(t *testing.T) {
		got, _, err := adapter.PoolDelegators(
			context.Background(), poolID, page,
		)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, strconv.Itoa(want), got[0].LiveStake)
	})
	t.Run("drep delegators", func(t *testing.T) {
		abstain := models.DrepTypeAlwaysAbstain
		got, _, err := adapter.DRepDelegators(
			context.Background(),
			DRepCredential{ID: "drep_always_abstain", Predefined: &abstain},
			page,
		)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, strconv.Itoa(want), got[0].Amount)
	})
	// Pool detail and PoolsExtended read each pool's live stake from the
	// maintained pool_live_stake rows; the per-pool reward balance join is
	// too slow to serve a request. Network's aggregate totals are not
	// counted here.
	require.Zero(t, counted.rewardBalanceReads.Load())
	require.Zero(t, counted.stakeByPoolsReads.Load())
}

// poolStakeReadCountingStore counts the per-pool stake reads that sum
// delegator rows instead of reading the maintained pool_live_stake rows.
type poolStakeReadCountingStore struct {
	metadata.MetadataStore
	rewardBalanceReads atomic.Uint64
	stakeByPoolsReads  atomic.Uint64
}

func (s *poolStakeReadCountingStore) GetRewardBalanceByPools(
	poolKeyHashes [][]byte, txn types.Txn,
) (map[string]uint64, error) {
	s.rewardBalanceReads.Add(1)
	return s.MetadataStore.GetRewardBalanceByPools(poolKeyHashes, txn)
}

func (s *poolStakeReadCountingStore) GetStakeByPools(
	poolKeyHashes [][]byte, txn types.Txn,
) (map[string]uint64, map[string]uint64, error) {
	s.stakeByPoolsReads.Add(1)
	return s.MetadataStore.GetStakeByPools(poolKeyHashes, txn)
}

// RebuildAddressTransactionIndex forwards the capability an API-mode database
// requires of its metadata store, which embedding the interface hides.
func (s *poolStakeReadCountingStore) RebuildAddressTransactionIndex(
	ctx context.Context,
	rebuild func(context.Context, models.Transaction) ([]models.AddressTransaction, error),
) error {
	return s.MetadataStore.(metadata.AddressTransactionIndexRebuilder).
		RebuildAddressTransactionIndex(ctx, rebuild)
}
