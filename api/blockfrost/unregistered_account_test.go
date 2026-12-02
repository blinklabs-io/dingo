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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Blockfrost serves an account for every stake address that has appeared in
// an output address, registered or not; only a credential seen nowhere is
// not found.
func TestNodeAdapterUnregisteredAccountSeenInOutputs(t *testing.T) {
	t.Parallel()

	adapter, raw, db := newDBBackedAdapter(t)
	ctx := t.Context()
	page := PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc}

	held, _, heldKey := testKeyAddress(t, 0x11, 0x22)
	seedAddressOutput(
		t, raw, db, held, bytes.Repeat([]byte{0xa1}, 32), 10, 5_000_000,
		nil, nil,
	)
	spent, _, spentKey := testKeyAddress(t, 0x12, 0x33)
	seedAddressOutput(
		t, raw, db, spent, bytes.Repeat([]byte{0xa2}, 32), 11, 1_000_000,
		nil, bytes.Repeat([]byte{0xa3}, 32),
	)
	heldAccount := newRewardHistoryStakeAddress(t, heldKey)
	spentAccount := newRewardHistoryStakeAddress(t, spentKey)
	unseenAccount := newRewardHistoryStakeAddress(
		t, bytes.Repeat([]byte{0x44}, 28),
	)

	info, err := adapter.Account(ctx, heldAccount)
	require.NoError(t, err)
	assert.False(t, info.Registered)
	assert.False(t, info.Active)
	assert.Nil(t, info.ActiveEpoch)
	assert.Nil(t, info.PoolID)
	assert.Nil(t, info.DrepID)
	assert.Equal(t, "5000000", info.ControlledAmount)
	assert.Equal(t, "0", info.RewardsSum)

	utxos, total, err := adapter.AccountUTXOs(ctx, heldAccount, page)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, utxos, 1)

	rewards, total, err := adapter.AccountRewardHistory(ctx, heldAccount, page)
	require.NoError(t, err)
	assert.Zero(t, total)
	assert.Empty(t, rewards)

	stake, total, err := adapter.AccountStakeHistory(ctx, heldAccount, page)
	require.NoError(t, err)
	assert.Zero(t, total)
	assert.Empty(t, stake)

	// The stake address stays on chain after its funds leave.
	utxos, total, err = adapter.AccountUTXOs(ctx, spentAccount, page)
	require.NoError(t, err)
	assert.Zero(t, total)
	assert.Empty(t, utxos)

	_, err = adapter.Account(ctx, unseenAccount)
	require.ErrorIs(t, err, models.ErrAccountNotFound)
	_, _, err = adapter.AccountUTXOs(ctx, unseenAccount, page)
	require.ErrorIs(t, err, models.ErrAccountNotFound)
	_, _, err = adapter.AccountStakeHistory(ctx, unseenAccount, page)
	require.ErrorIs(t, err, models.ErrAccountNotFound)
}
