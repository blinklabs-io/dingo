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
	"encoding/hex"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// Blockfrost lists one row per address and transaction and orders the
// addresses of one transaction by when each address first appeared on chain
// (db-sync's address id): an address seen earlier comes first, and addresses
// first paid by the same transaction follow its output order. Descending
// order reverses the whole listing.
func TestNodeAdapterAccountTransactionsOrderAddressesByFirstSeen(t *testing.T) {
	t.Parallel()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	adapter, raw, _ := newDBBackedAdapter(t, nodeConfig)
	stake := bytes.Repeat([]byte{0x90}, lcommon.AddressHashSize)
	// Payment keys chosen so that byte order contradicts first-seen order.
	older := bytes.Repeat([]byte{0xf1}, lcommon.AddressHashSize)
	newer := bytes.Repeat([]byte{0x01}, lcommon.AddressHashSize)
	firstOut := bytes.Repeat([]byte{0xe0}, lcommon.AddressHashSize)
	secondOut := bytes.Repeat([]byte{0x02}, lcommon.AddressHashSize)

	blockHashes := make([][]byte, 3)
	for i := range blockHashes {
		height := uint64(i + 1)
		blockHashes[i] = fill32(byte(0x80 + i))
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
			Hash: blockHashes[i], Slot: height * 10, Number: height,
			ID:   height + database.BlockInitialIndex,
			Cbor: []byte{byte(height)},
		}, nil))
	}
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(30, blockHashes[2]),
		BlockNumber: 3,
	})

	output := func(payment []byte, idx uint32) models.Utxo {
		return models.Utxo{
			PaymentKey: payment, StakingKey: stake, OutputIdx: idx,
			Amount: 1_000_000,
		}
	}
	seeded := []struct {
		hash     []byte
		outputs  []models.Utxo
		payments [][]byte
	}{
		{fill32(0x71), []models.Utxo{output(older, 0)}, [][]byte{older}},
		// Spends older's output and pays newer for the first time.
		{
			fill32(0x72), []models.Utxo{output(newer, 0)},
			[][]byte{newer, older},
		},
		// Pays two new addresses; the higher key is output 0.
		{
			fill32(0x73),
			[]models.Utxo{output(firstOut, 0), output(secondOut, 1)},
			[][]byte{secondOut, firstOut},
		},
	}
	for i, s := range seeded {
		// Slot zero keeps the block time at genesis, so the association
		// rows order the transactions by tx_index alone.
		tx := &models.Transaction{
			Hash: s.hash, BlockHash: blockHashes[i], Valid: true,
			Outputs: s.outputs,
		}
		for j := range tx.Outputs {
			tx.Outputs[j].TxId = s.hash
		}
		insertAdapterTransaction(t, raw, tx)
		// Inserted in an order unrelated to first-seen.
		for _, payment := range s.payments {
			_, err := raw.Exec(`
INSERT INTO address_transaction (
    payment_key_id, payment_script, staking_key_id, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, FALSE, ?, 0, ?, 0, ?)`,
				testutil.CredentialID(t, raw, payment),
				testutil.CredentialID(t, raw, stake), tx.ID, i,
			)
			require.NoError(t, err)
		}
	}

	type row struct {
		payment []byte
		tx      byte
	}
	want := []row{
		{older, 0x71},
		{older, 0x72},
		{newer, 0x72},
		{firstOut, 0x73},
		{secondOut, 0x73},
	}
	render := func(rows []row) []string {
		ret := make([]string, 0, len(rows))
		for _, r := range rows {
			addr, err := lcommon.NewAddressFromParts(
				lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet,
				r.payment, stake,
			)
			require.NoError(t, err)
			ret = append(ret, addr.String()+"/"+hex.EncodeToString(fill32(r.tx)))
		}
		return ret
	}
	account := newRewardHistoryStakeAddress(t, stake)
	list := func(order string, count, page int) []string {
		rows, total, err := adapter.AccountTransactions(
			t.Context(), account, TransactionRangeParams{
				Pagination: PaginationParams{
					Count: count, Page: page, Order: order,
				},
			},
		)
		require.NoError(t, err)
		require.Equal(t, len(want), total)
		ret := make([]string, 0, len(rows))
		for _, r := range rows {
			ret = append(ret, r.Address+"/"+r.TxHash)
		}
		return ret
	}

	require.Equal(t, render(want), list(PaginationOrderAsc, 100, 1))
	desc := slices.Clone(want)
	slices.Reverse(desc)
	require.Equal(t, render(desc), list(PaginationOrderDesc, 100, 1))
	// A page boundary inside a transaction keeps the same order.
	require.Equal(t, render(want[2:4]), list(PaginationOrderAsc, 2, 2))
}

// A key and a script payment credential sharing hash bytes are distinct
// addresses: the script address first paid in a later transaction orders by
// that transaction's outputs, not by the key address seen before it.
func TestNodeAdapterAccountTransactionsKeepKeyAndScriptCredentialsApart(t *testing.T) {
	t.Parallel()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	adapter, raw, _ := newDBBackedAdapter(t, nodeConfig)
	stake := bytes.Repeat([]byte{0x91}, lcommon.AddressHashSize)
	shared := bytes.Repeat([]byte{0x01}, lcommon.AddressHashSize)
	other := bytes.Repeat([]byte{0xff}, lcommon.AddressHashSize)

	blockHashes := make([][]byte, 2)
	for i := range blockHashes {
		height := uint64(i + 1)
		blockHashes[i] = fill32(byte(0xa0 + i))
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
			Hash: blockHashes[i], Slot: height * 10, Number: height,
			ID:   height + database.BlockInitialIndex,
			Cbor: []byte{byte(height)},
		}, nil))
	}
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(20, blockHashes[1]),
		BlockNumber: 2,
	})

	type payment struct {
		key    []byte
		script bool
	}
	seeded := []struct {
		hash     []byte
		payments []payment
	}{
		{fill32(0x61), []payment{{shared, false}}},
		// Pays other at output 0 and the script credential at output 1.
		{fill32(0x62), []payment{{other, false}, {shared, true}}},
	}
	for i, s := range seeded {
		tx := &models.Transaction{
			Hash: s.hash, BlockHash: blockHashes[i], Valid: true,
		}
		for j, p := range s.payments {
			tx.Outputs = append(tx.Outputs, models.Utxo{
				TxId: s.hash, PaymentKey: p.key, PaymentScript: p.script,
				StakingKey: stake, OutputIdx: uint32(j), Amount: 1_000_000,
			})
		}
		insertAdapterTransaction(t, raw, tx)
		for _, p := range slices.Backward(s.payments) {
			_, err := raw.Exec(`
INSERT INTO address_transaction (
    payment_key_id, payment_script, staking_key_id, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, ?, ?, 0, ?, 0, ?)`,
				testutil.CredentialID(t, raw, p.key), p.script,
				testutil.CredentialID(t, raw, stake), tx.ID, i,
			)
			require.NoError(t, err)
		}
	}

	rows, total, err := adapter.AccountTransactions(
		t.Context(), newRewardHistoryStakeAddress(t, stake),
		TransactionRangeParams{
			Pagination: PaginationParams{
				Count: 100, Page: 1, Order: PaginationOrderAsc,
			},
		},
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	otherAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet,
		other, stake,
	)
	require.NoError(t, err)
	sharedKeyAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet,
		shared, stake,
	)
	require.NoError(t, err)
	sharedScriptAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeScriptKey, lcommon.AddressNetworkTestnet,
		shared, stake,
	)
	require.NoError(t, err)
	first := hex.EncodeToString(fill32(0x61))
	second := hex.EncodeToString(fill32(0x62))
	require.Equal(t, first, rows[0].TxHash)
	require.Equal(t, sharedKeyAddr.String(), rows[0].Address)
	require.Equal(t, second, rows[1].TxHash)
	require.Equal(t, otherAddr.String(), rows[1].Address)
	require.Equal(t, second, rows[2].TxHash)
	require.Equal(t, sharedScriptAddr.String(), rows[2].Address)
}
