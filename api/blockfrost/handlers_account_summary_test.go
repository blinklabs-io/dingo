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
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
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

// TestAddPoolRewardBalancesAddsDelegatedRewards requires Blockfrost live
// stake to add each pool's delegated reward balances to its UTxO stake and
// to leave a pool with none unchanged.
func TestAddPoolRewardBalancesAddsDelegatedRewards(t *testing.T) {
	t.Parallel()
	_, _, db := newDBBackedAdapter(t)
	pool := bytes.Repeat([]byte{0xc1}, 28)
	empty := bytes.Repeat([]byte{0xc2}, 28)
	for i, reward := range []uint64{4_000_000, 1_000_000} {
		require.NoError(t, db.CreateAccount(context.Background(), nil, &models.Account{
			StakingKey: bytes.Repeat([]byte{byte(0xd0 + i)}, 28),
			Pool:       pool,
			Active:     true,
			Reward:     types.Uint64(reward),
		}))
	}
	stakes := map[string]uint64{string(pool): 2_000_000, string(empty): 3_000_000}

	require.NoError(t, addPoolRewardBalances(
		db, [][]byte{pool, empty}, stakes, nil,
	))
	require.EqualValues(t, 7_000_000, stakes[string(pool)])
	require.EqualValues(t, 3_000_000, stakes[string(empty)])
}
