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

package database

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

func TestAccountWithdrawalHistoryReadsIngestedWithdrawals(t *testing.T) {
	t.Parallel()
	// The seeded inputs have no address, which only an API-mode store
	// requires.
	db := openTestDBWithStorageMode(t, "")
	ctx := context.Background()

	stakeKey := bytes.Repeat([]byte{0x61}, 28)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)

	type withdrawal struct {
		tx         lcommon.Transaction
		point      ocommon.Point
		blockIndex uint32
		amount     uint64
	}
	newWithdrawal := func(
		seed byte,
		slot uint64,
		blockIndex uint32,
		amount uint64,
	) withdrawal {
		t.Helper()
		input, inputErr := mockledger.NewSimpleTransactionInput(
			bytes.Repeat([]byte{seed + 0x10}, 32),
			0,
		)
		require.NoError(t, inputErr)
		builder := mockledger.NewTransactionBuilder()
		builder.WithId(bytes.Repeat([]byte{seed}, 32))
		builder.WithInputs(input)
		builder.WithOutputs(output)
		transaction, buildErr := builder.Build()
		require.NoError(t, buildErr)
		return withdrawal{
			tx: transaction,
			point: ocommon.Point{
				Slot: slot,
				Hash: bytes.Repeat([]byte{seed + 0x20}, 32),
			},
			blockIndex: blockIndex,
			amount:     amount,
		}
	}
	withdrawals := []withdrawal{
		newWithdrawal(0x41, 51_000, 3, 7_000_000),
		newWithdrawal(0x42, 52_000, 1, 2_500_000),
	}

	seedInputs := make([]models.Utxo, 0, len(withdrawals))
	for _, w := range withdrawals {
		input := w.tx.Consumed()[0]
		seedInputs = append(seedInputs, models.Utxo{
			TxId:      input.Id().Bytes(),
			OutputIdx: input.Index(),
			AddedSlot: 1,
			Amount:    1_000_000,
		})
	}
	seedTxn := db.MetadataTxn(ctx, true)
	require.NoError(t, seedTxn.Do(func(txn *Txn) error {
		if err := db.Metadata().ImportUtxos(seedInputs, txn.Metadata()); err != nil {
			return err
		}
		return db.Metadata().CreateAccount(txn.Metadata(), &models.Account{
			StakingKey: stakeKey,
			AddedSlot:  1,
			Active:     true,
		})
	}))
	seedTxn.Release()

	for _, w := range withdrawals {
		var blockHash, txHash [32]byte
		copy(blockHash[:], w.point.Hash)
		copy(txHash[:], w.tx.Hash().Bytes())
		offset := CborOffset{
			BlockSlot:  w.point.Slot,
			BlockHash:  blockHash,
			ByteLength: 1,
		}
		require.NoError(t, db.SetGapBlockTransaction(
			ctx, w.tx, w.point, w.blockIndex, nil, &BlockIngestionResult{
				TxOffsets:   map[[32]byte]CborOffset{txHash: offset},
				UtxoOffsets: map[UtxoRef]CborOffset{{TxId: txHash}: offset},
			}, nil, 0,
		))
		require.NoError(t, db.Metadata().AddAccountRewardByCredential(
			0, stakeKey, w.amount, w.point.Slot-1, []byte("credit"), nil,
		))
		require.NoError(t, db.Metadata().ApplyAccountRewardWithdrawal(
			0, stakeKey, w.amount, w.point.Slot, txHash[:], nil,
		))
	}

	total, err := db.CountAccountWithdrawalHistoryByCredential(
		ctx, 0, stakeKey, nil,
	)
	require.NoError(t, err)
	require.Equal(t, len(withdrawals), total)

	for _, tc := range []struct {
		order string
		want  []withdrawal
	}{
		{"asc", withdrawals},
		{"desc", []withdrawal{withdrawals[1], withdrawals[0]}},
	} {
		rows, err := db.GetAccountWithdrawalHistoryByCredential(
			ctx, 0, stakeKey, 10, 0, tc.order, nil,
		)
		require.NoError(t, err, tc.order)
		require.Len(t, rows, len(tc.want), tc.order)
		for i, w := range tc.want {
			require.Equal(t, w.tx.Hash().Bytes(), rows[i].TxHash, tc.order)
			require.Equal(t, w.amount, rows[i].Amount, tc.order)
			require.Equal(t, w.point.Slot, rows[i].TxSlot, tc.order)
			require.Equal(t, w.blockIndex, rows[i].BlockIndex, tc.order)
			require.Equal(t, w.point.Hash, rows[i].BlockHash, tc.order)
		}
	}

	page, err := db.GetAccountWithdrawalHistoryByCredential(
		ctx, 0, stakeKey, 1, 1, "asc", nil,
	)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, withdrawals[1].tx.Hash().Bytes(), page[0].TxHash)
}
