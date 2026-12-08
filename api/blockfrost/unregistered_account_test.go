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
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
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

// Key and script hashes share one namespace: an output staked to a script
// does not make the key credential with the same hash known.
func TestNodeAdapterUnregisteredAccountMatchesCredentialType(t *testing.T) {
	t.Parallel()

	adapter, raw, db := newDBBackedAdapter(t)
	ctx := t.Context()
	page := PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc}

	hash := bytes.Repeat([]byte{0x55}, lcommon.AddressHashSize)
	scriptStaked, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyScript,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x54}, lcommon.AddressHashSize),
		hash,
	)
	require.NoError(t, err)
	seedAddressOutput(
		t, raw, db, scriptStaked, bytes.Repeat([]byte{0xb1}, 32), 10,
		2_000_000, nil, nil,
	)
	scriptAccount, err := stakeAddressFromCredential(
		lcommon.Credential{
			CredType:   lcommon.CredentialTypeScriptHash,
			Credential: lcommon.CredentialHash(hash),
		},
		lcommon.AddressNetworkTestnet,
	)
	require.NoError(t, err)
	keyAccount := newRewardHistoryStakeAddress(t, hash)

	_, err = adapter.Account(ctx, scriptAccount)
	require.NoError(t, err)
	_, err = adapter.Account(ctx, keyAccount)
	require.ErrorIs(t, err, models.ErrAccountNotFound)
	_, _, err = adapter.AccountUTXOs(ctx, keyAccount, page)
	require.ErrorIs(t, err, models.ErrAccountNotFound)
}

// Whether a credential is known depends on its output rows alone, so a
// spent output whose CBOR is no longer available still makes it known.
func TestNodeAdapterUnregisteredAccountSpentOutputWithoutCbor(t *testing.T) {
	t.Parallel()

	adapter, raw, _ := newDBBackedAdapter(t)
	addr, _, stakeKey := testKeyAddress(t, 0x61, 0x62)
	txHash := bytes.Repeat([]byte{0xc1}, 32)
	spender := bytes.Repeat([]byte{0xc2}, 32)
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash: txHash, Slot: 10, Valid: true,
		Outputs: []models.Utxo{{
			TxId:       txHash,
			PaymentKey: addr.PaymentKeyHash().Bytes(),
			StakingKey: stakeKey,
			AddedSlot:  10,
			Amount:     types.Uint64(1_000_000),
		}},
	})
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash: spender, Slot: 11, Valid: true,
	})
	_, err := raw.Exec(
		`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) SELECT id, (SELECT id FROM "transaction" WHERE hash = ?), 11 FROM utxo WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`,
		spender, txHash,
	)
	require.NoError(t, err)

	info, err := adapter.Account(
		t.Context(), newRewardHistoryStakeAddress(t, stakeKey),
	)
	require.NoError(t, err)
	assert.False(t, info.Registered)
	assert.Equal(t, "0", info.ControlledAmount)
}

// A pool registration names its reward account and owners as stake
// addresses, and Blockfrost serves an account for each of them even when it
// was never registered and no output carries it.
func TestNodeAdapterUnregisteredAccountNamedByPoolRegistration(t *testing.T) {
	t.Parallel()

	adapter, raw, _ := newDBBackedAdapter(t)
	ctx := t.Context()
	page := PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc}

	rewardKey := bytes.Repeat([]byte{0x71}, lcommon.AddressHashSize)
	ownerKey := bytes.Repeat([]byte{0x72}, lcommon.AddressHashSize)
	result, err := raw.Exec(
		`INSERT INTO pool (pool_key_hash) VALUES (?)`,
		bytes.Repeat([]byte{0x70}, lcommon.AddressHashSize),
	)
	require.NoError(t, err)
	poolID, err := result.LastInsertId()
	require.NoError(t, err)
	result, err = raw.Exec(
		`INSERT INTO pool_registration (pool_id, pool_key_hash, reward_account, reward_account_credential_tag, added_slot, pledge, cost) VALUES (?, ?, ?, 0, 5, '1', '2')`,
		poolID, bytes.Repeat([]byte{0x70}, lcommon.AddressHashSize), rewardKey,
	)
	require.NoError(t, err)
	regID, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = raw.Exec(
		`INSERT INTO pool_registration_owner (key_hash, pool_registration_id, pool_id) VALUES (?, ?, ?)`,
		ownerKey, regID, poolID,
	)
	require.NoError(t, err)

	for _, key := range [][]byte{rewardKey, ownerKey} {
		account := newRewardHistoryStakeAddress(t, key)
		info, err := adapter.Account(ctx, account)
		require.NoError(t, err)
		assert.False(t, info.Registered)
		assert.Equal(t, "0", info.ControlledAmount)

		addrs, total, err := adapter.AccountAssociatedAddresses(
			ctx, account, page,
		)
		require.NoError(t, err)
		assert.Zero(t, total)
		assert.Empty(t, addrs)
	}

	// Reward accounts carry their credential type; the script credential
	// with the same hash is still unknown.
	scriptAccount, err := stakeAddressFromCredential(
		lcommon.Credential{
			CredType:   lcommon.CredentialTypeScriptHash,
			Credential: lcommon.CredentialHash(rewardKey),
		},
		lcommon.AddressNetworkTestnet,
	)
	require.NoError(t, err)
	_, err = adapter.Account(ctx, scriptAccount)
	require.ErrorIs(t, err, models.ErrAccountNotFound)
}

// A key credential that only a pool registration names shares its hash
// with a script stake credential holding an output. The key account's UTxOs
// match its own credential type, so the script account's output stays out.
func TestNodeAdapterPoolNamedKeyAccountExcludesScriptUtxos(t *testing.T) {
	t.Parallel()

	adapter, raw, db := newDBBackedAdapter(t)
	ctx := t.Context()
	page := PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc}

	hash := bytes.Repeat([]byte{0x73}, lcommon.AddressHashSize)
	poolKey := bytes.Repeat([]byte{0x74}, lcommon.AddressHashSize)
	result, err := raw.Exec(`INSERT INTO pool (pool_key_hash) VALUES (?)`, poolKey)
	require.NoError(t, err)
	poolID, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = raw.Exec(
		`INSERT INTO pool_registration (pool_id, pool_key_hash, reward_account, reward_account_credential_tag, added_slot, pledge, cost) VALUES (?, ?, ?, 0, 5, '1', '2')`,
		poolID, poolKey, hash,
	)
	require.NoError(t, err)

	scriptStaked, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyScript,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x75}, lcommon.AddressHashSize),
		hash,
	)
	require.NoError(t, err)
	seedAddressOutput(
		t, raw, db, scriptStaked, bytes.Repeat([]byte{0xb3}, 32), 10,
		2_000_000, nil, nil,
	)
	scriptAccount, err := stakeAddressFromCredential(
		lcommon.Credential{
			CredType:   lcommon.CredentialTypeScriptHash,
			Credential: lcommon.CredentialHash(hash),
		},
		lcommon.AddressNetworkTestnet,
	)
	require.NoError(t, err)
	keyAccount := newRewardHistoryStakeAddress(t, hash)

	utxos, total, err := adapter.AccountUTXOs(ctx, keyAccount, page)
	require.NoError(t, err)
	assert.Zero(t, total)
	assert.Empty(t, utxos)

	utxos, total, err = adapter.AccountUTXOs(ctx, scriptAccount, page)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	assert.Len(t, utxos, 1)
}
