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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// accountOutput is one output of a transaction paying an account.
type accountOutput struct {
	payment []byte
	script  bool
	index   uint32
	assets  []models.Asset
}

// addAccountTransaction records a transaction at slot and blockIndex with
// the given outputs to the stake credential, and one address_transaction
// row per payment credential and kind it pays, as the indexer writes them.
func (fx *epochFixture) addAccountTransaction(
	t *testing.T,
	hash []byte,
	slot uint64,
	blockIndex uint32,
	tag uint8,
	staking []byte,
	outputs ...accountOutput,
) {
	t.Helper()
	tx := &models.Transaction{
		Hash: hash, Slot: slot, BlockIndex: blockIndex, Valid: true,
	}
	for _, out := range outputs {
		tx.Outputs = append(tx.Outputs, models.Utxo{
			TxId: hash, OutputIdx: out.index, PaymentKey: out.payment,
			PaymentScript: out.script, StakingKey: staking,
			CredentialTag: tag, Amount: types.Uint64(1_000_000),
			AddedSlot: slot, Assets: out.assets,
		})
	}
	insertAdapterTransaction(t, fx.raw, tx)
	type address struct {
		payment string
		script  bool
	}
	seen := map[address]bool{}
	for _, out := range outputs {
		key := address{payment: string(out.payment), script: out.script}
		if seen[key] {
			continue
		}
		seen[key] = true
		_, err := fx.raw.Exec(
			`INSERT INTO address_transaction (payment_key_id, payment_script, staking_key_id, credential_tag, transaction_id, slot, tx_index) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			testutil.CredentialID(t, fx.raw, out.payment), out.script,
			testutil.CredentialID(t, fx.raw, staking), tag, tx.ID, slot, blockIndex,
		)
		require.NoError(t, err)
	}
}

func (fx *epochFixture) addStakeAccount(
	t *testing.T,
	tag uint8,
	staking []byte,
) {
	t.Helper()
	require.NoError(t, fx.adapter.db().CreateAccount(
		context.Background(), nil, &models.Account{
			CredentialTag: tag, StakingKey: staking, Active: true,
			AddedSlot: 10, CreatedSlot: 10,
		},
	))
}

// TestNodeAdapterAccountAddressesFirstPaidOrder lists Preview account
// stake_test1uq70zpxr…'s addresses as Blockfrost does: by the first output
// paying each, with a script payment credential rendered as a script
// address. The two payment credentials 0x00… and 0xee…/0xff… are added to
// show the order is not credential byte order: 0x00… is first paid by the
// same transaction as 59a38a12…, at a later output, and again by a later
// transaction that first pays 0xee… and 0xff….
func TestNodeAdapterAccountAddressesFirstPaidOrder(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	staking := mustHex("3cf104c3f49a0337f2396862fd9374cbf1e2d3704c7c41dffb7c6f69")
	fx.addStakeAccount(t, 0, staking)
	const account = "stake_test1uq70zpxr7jdqxdlj895x9lvnwn9lrcknwpx8cswlld7x76gtzvrjp"

	keyA := mustHex("02bfce8ba41fbec162c147684f4e6802524d7af76ee7cee2e5ba3a5b")
	keyB := mustHex("38f4b4058961ea3e9c70f115f72f8e4e3435e60acb5d7a33a6b6f8e5")
	script := mustHex("59a38a122f5278190f6f34230b7376eb8bebabf92f87240d2271e012")
	low := bytes32of(28, 0x00)
	ee, ff := bytes32of(28, 0xee), bytes32of(28, 0xff)
	fx.addAccountTransaction(t,
		mustHex("a2ce9869632a537ff73837e203de61ad4ca8b082d4e27401e9335e855cf95068"),
		6629153, 3, 0, staking, accountOutput{payment: keyA})
	fx.addAccountTransaction(t,
		mustHex("fb5526c0d9bc41f56d89555e51d1e2b3120752ecc147866d62b8ce1bb82a980f"),
		6637701, 3, 0, staking, accountOutput{payment: keyB})
	fx.addAccountTransaction(t,
		mustHex("45885e49775dbb397b5da965368e1dc77e1b02b2292bbc6e66fce42cd621821d"),
		11442006, 40, 0, staking,
		accountOutput{payment: script, script: true},
		accountOutput{payment: low, index: 1})
	fx.addAccountTransaction(t, fill32(0x51), 11442100, 0, 0, staking,
		accountOutput{payment: low},
		accountOutput{payment: ff, index: 1},
		accountOutput{payment: ee, index: 2})

	page := func(order string, count, number int) []string {
		t.Helper()
		rows, total, err := fx.adapter.AccountAssociatedAddresses(
			ctx, account,
			PaginationParams{Count: count, Page: number, Order: order},
		)
		require.NoError(t, err)
		require.Equal(t, 6, total)
		ret := make([]string, 0, len(rows))
		for _, row := range rows {
			ret = append(ret, row.Address)
		}
		return ret
	}
	all := page(PaginationOrderAsc, 100, 1)
	require.Len(t, all, 6)
	assert.Equal(t, []string{
		"addr_test1qqptln5t5s0mastzc9rksn6wdqp9ynt67ahw0nhzukar5keu7yzv8ay6qvmlywtgvt7exaxt783dxuzv03qal7muda5surhhy9",
		"addr_test1qqu0fdq939s7505uwrc3tae03e8rgd0xpt94673n56m03efu7yzv8ay6qvmlywtgvt7exaxt783dxuzv03qal7muda5snq24zy",
		"addr_test1zpv68zsj9af8sxg0du6zxzmnwm4ch6atlyhcwfqdyfc7qy3u7yzv8ay6qvmlywtgvt7exaxt783dxuzv03qal7muda5srdg8p9",
	}, all[:3], "the Preview fixture's addresses")
	lowAddress, ffAddress, eeAddress := all[3], all[4], all[5]
	assert.Contains(t, lowAddress, "addr_test1qqqqqqq")
	assert.Equal(t,
		[]string{eeAddress, ffAddress, lowAddress, all[2]},
		page(PaginationOrderDesc, 4, 1),
	)
	assert.Equal(t, []string{all[2], lowAddress}, page(PaginationOrderAsc, 2, 2))
	assert.NotEqual(t, ffAddress, eeAddress)
}

// TestNodeAdapterAccountAddressesScriptCredentials renders an address whose
// payment and stake credentials are both scripts: Preview's dormant
// stake_test17z3asy8j… is paid only by addr_test1xznnmfk4….
func TestNodeAdapterAccountAddressesScriptCredentials(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	staking := mustHex("a3d810f289e4e7658599e9a77e8239d2e84f64a3175ccdb3eff7a5c3")
	fx.addStakeAccount(t, 1, staking)
	fx.addAccountTransaction(t,
		mustHex("09855d2e078aeccfcc866361002a7b59714328a682bcb5c0dde40f3426fec2bf"),
		41126741, 0, 1, staking, accountOutput{
			payment: mustHex("a73da6d58ba98ea23bf64b39a72f76208a7cc7ea595e178b95a22330"),
			script:  true,
		})
	rows, total, err := fx.adapter.AccountAssociatedAddresses(
		context.Background(),
		"stake_test17z3asy8j38jwwev9n856wl5z88fwsnmy5vt4endnalm6tsc33dwc2",
		PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	assert.Equal(t, []AccountAssociatedAddressInfo{{
		Address: "addr_test1xznnmfk43w5cag3m7e9nnfe0wcsg5lx8afv4u9utjk3zxv9rmqg09z0yuajctx0f5algywwjap8kfgchtnxm8mlh5hpskzjeaz",
	}}, rows)
}

// TestNodeAdapterAccountAddressesSeparateKeyAndScript lists a payment hash
// that one transaction pays both as a key and as a script as two addresses,
// as Blockfrost's DISTINCT ON (payment_cred, address_has_script) does, in
// output order.
func TestNodeAdapterAccountAddressesSeparateKeyAndScript(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	staking := mustHex("3cf104c3f49a0337f2396862fd9374cbf1e2d3704c7c41dffb7c6f69")
	fx.addStakeAccount(t, 0, staking)
	payment := mustHex("59a38a122f5278190f6f34230b7376eb8bebabf92f87240d2271e012")
	fx.addAccountTransaction(t, fill32(0x52), 11442006, 40, 0, staking,
		accountOutput{payment: payment, index: 1},
		accountOutput{payment: payment, script: true})
	rows, total, err := fx.adapter.AccountAssociatedAddresses(
		context.Background(),
		"stake_test1uq70zpxr7jdqxdlj895x9lvnwn9lrcknwpx8cswlld7x76gtzvrjp",
		PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Equal(t, []AccountAssociatedAddressInfo{
		{Address: "addr_test1zpv68zsj9af8sxg0du6zxzmnwm4ch6atlyhcwfqdyfc7qy3u7yzv8ay6qvmlywtgvt7exaxt783dxuzv03qal7muda5srdg8p9"},
		{Address: "addr_test1qpv68zsj9af8sxg0du6zxzmnwm4ch6atlyhcwfqdyfc7qy3u7yzv8ay6qvmlywtgvt7exaxt783dxuzv03qal7muda5svz3ul3"},
	}, rows)
}

// TestNodeAdapterAccountAddressAssetsFirstHeldOrder lists the native assets
// of Preview account stake_test1uq70zpxr… as Blockfrost does: ascending by
// the earliest live output holding each asset, descending by the latest,
// not by policy id. The holdings are Preview's, at their chain positions,
// plus a later output holding the two earliest assets again, which moves
// them to the front of the descending list in name order.
func TestNodeAdapterAccountAddressAssetsFirstHeldOrder(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	staking := mustHex("3cf104c3f49a0337f2396862fd9374cbf1e2d3704c7c41dffb7c6f69")
	fx.addStakeAccount(t, 0, staking)
	const account = "stake_test1uq70zpxr7jdqxdlj895x9lvnwn9lrcknwpx8cswlld7x76gtzvrjp"
	payment := mustHex("02bfce8ba41fbec162c147684f4e6802524d7af76ee7cee2e5ba3a5b")
	unit := func(policy, name string, amount uint64) models.Asset {
		return models.Asset{
			PolicyId: mustHex(policy), Name: mustHex(name),
			Amount: types.Uint64(amount),
		}
	}
	for _, held := range []struct {
		tx         string
		slot       uint64
		blockIndex uint32
		asset      models.Asset
	}{
		// Written out of chain order.
		{"0d20c657880caf51f6a27e17e1ef7becf4726ea143eb34eed047e93f463591c5", 52081884, 0,
			unit("009e26bc34eb06487b74d94476d9377a2b4869c7562c7c3b80874a8a", "48656c6c6f4e4654", 1)},
		{"2e8f529998788e2b93b4da2c11b645cf1dcff583c07f341b02777fecd815e6b5", 9280200, 5,
			unit("10c6c46f8e48850fcb416745e3fdbe35bacb80bb560d6cb31889cc00", "", 1000000)},
		{"a2ce9869632a537ff73837e203de61ad4ca8b082d4e27401e9335e855cf95068", 6629153, 3,
			unit("56455542e52eb9b2a823a045d679ae063c09b2c8c4d9c376294315c0", "000de140426c6f636b66726f7374", 1)},
		{"c2bfbaf865b3ae3565bb09bd3b15a1c3262844d405d64c1c930e64e326c423c3", 9279588, 1,
			unit("e31c1656c2e6d1766187ed2d1f7340c47b0c4f191fb2363142ddb42f", "", 1000000)},
		{"fb5526c0d9bc41f56d89555e51d1e2b3120752ecc147866d62b8ce1bb82a980f", 6637701, 3,
			unit("56455542e52eb9b2a823a045d679ae063c09b2c8c4d9c376294315c0", "000de140426c6f636b66726f73744e4654", 1)},
		{"8d5f6716654388141cf3c00320ceadaa1e25095a282cdc5147fbc92ca31c0cd2", 8785801, 4,
			unit("65d08640ec164353832b2425a3b1895c1c3fb7b461c67082e7f6e799", "46696e616e636542696e6172696573434950323576325465737430", 1000000)},
	} {
		fx.addAccountTransaction(t, mustHex(held.tx), held.slot,
			held.blockIndex, 0, staking,
			accountOutput{payment: payment, assets: []models.Asset{held.asset}})
	}
	fx.addAccountTransaction(t, fill32(0x53), 60000000, 0, 0, staking,
		accountOutput{payment: payment, assets: []models.Asset{
			unit("56455542e52eb9b2a823a045d679ae063c09b2c8c4d9c376294315c0", "000de140426c6f636b66726f73744e4654", 1),
			unit("56455542e52eb9b2a823a045d679ae063c09b2c8c4d9c376294315c0", "000de140426c6f636b66726f7374", 1),
		}})
	units := func(order string, count, number int) []string {
		t.Helper()
		rows, total, err := fx.adapter.AccountAddressAssets(ctx, account,
			PaginationParams{Count: count, Page: number, Order: order})
		require.NoError(t, err)
		require.Equal(t, 6, total)
		ret := make([]string, 0, len(rows))
		for _, row := range rows {
			ret = append(ret, row.Unit)
		}
		return ret
	}
	asc := []string{
		"56455542e52eb9b2a823a045d679ae063c09b2c8c4d9c376294315c0000de140426c6f636b66726f7374",
		"56455542e52eb9b2a823a045d679ae063c09b2c8c4d9c376294315c0000de140426c6f636b66726f73744e4654",
		"65d08640ec164353832b2425a3b1895c1c3fb7b461c67082e7f6e79946696e616e636542696e6172696573434950323576325465737430",
		"e31c1656c2e6d1766187ed2d1f7340c47b0c4f191fb2363142ddb42f",
		"10c6c46f8e48850fcb416745e3fdbe35bacb80bb560d6cb31889cc00",
		"009e26bc34eb06487b74d94476d9377a2b4869c7562c7c3b80874a8a48656c6c6f4e4654",
	}
	assert.Equal(t, asc, units(PaginationOrderAsc, 100, 1))
	assert.Equal(t, asc[2:4], units(PaginationOrderAsc, 2, 2))
	assert.Equal(t,
		[]string{asc[0], asc[1], asc[5]},
		units(PaginationOrderDesc, 3, 1),
	)
	assert.Equal(t,
		[]string{asc[4], asc[3], asc[2]},
		units(PaginationOrderDesc, 3, 2),
	)
}
