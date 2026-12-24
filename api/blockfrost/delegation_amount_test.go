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
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Blockfrost reports a delegation's amount as the lovelace output of the
// transaction that carried it (db-sync's tx.out_sum).
func TestNodeAdapterDelegationAmountIsTransactionOutput(t *testing.T) {
	t.Parallel()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	root, err := mockfixtures.ExtractEmbeddedFixtures(t.TempDir())
	require.NoError(t, err)
	block := goldenBlock(t, root, "Block_Conway")

	stakingKey := bytes.Repeat([]byte{0x62}, lcommon.Blake2b224Size)
	pool := bytes.Repeat([]byte{0x63}, lcommon.Blake2b224Size)
	delegTx := bytes.Repeat([]byte{0x64}, 32)
	importedTx := bytes.Repeat([]byte{0x65}, 32)
	expiredTx := bytes.Repeat([]byte{0x66}, 32)
	history := &malformedHashStore{
		delegations: []models.AccountDelegationHistoryRow{
			{
				PoolKeyHash: pool,
				TxHash:      delegTx,
				TxSlot:      10,
				BlockHash:   block.Hash().Bytes(),
			},
			{
				PoolKeyHash: pool,
				TxHash:      importedTx,
				TxSlot:      10,
				BlockHash:   block.Hash().Bytes(),
			},
			{
				PoolKeyHash: pool,
				TxHash:      expiredTx,
				TxSlot:      10,
				BlockHash:   block.Hash().Bytes(),
			},
		},
	}
	store := &expiredTransactionStore{
		malformedHashStore: history,
		expired:            expiredTx,
	}
	adapter, raw, db := newDBBackedAdapterWithIndexer(
		t,
		dbtest.IndexerOptions{
			WrapMetadata: func(inner metadata.MetadataStore) metadata.MetadataStore {
				store.MetadataStore = inner
				return store
			},
		},
		nodeConfig,
	)
	seedEpochs(t, adapter, raw, 0, 1)
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash:     block.Hash().Bytes(),
		PrevHash: block.PrevHash().Bytes(),
		Slot:     block.SlotNumber(),
		Number:   block.BlockNumber(),
		ID:       block.BlockNumber() + database.BlockInitialIndex,
		Type:     uint(block.Type()),
		Cbor:     block.Cbor(),
	}, nil))
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			StakingKey: stakingKey, Pool: pool, Active: true,
		}),
	)
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash: delegTx, Slot: 10, Valid: true,
		Outputs: []models.Utxo{
			{
				TxId:      delegTx,
				OutputIdx: 0,
				AddedSlot: 10,
				Amount:    types.Uint64(9_997_816_943),
			},
			{
				TxId:      delegTx,
				OutputIdx: 1,
				AddedSlot: 10,
				Amount:    types.Uint64(3_000_000),
			},
		},
	})

	rows, total, err := adapter.AccountDelegationHistory(
		t.Context(),
		newRewardHistoryStakeAddress(t, stakingKey),
		PaginationParams{Count: 10, Page: 1},
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Len(t, rows, 3)
	assert.Equal(t, "10000816943", rows[0].Amount)
	assert.Equal(
		t,
		"0",
		rows[1].Amount,
		"a transaction the store does not hold",
	)
	assert.Equal(
		t,
		"0",
		rows[2].Amount,
		"a transaction whose metadata names an expired block",
	)
}

// expiredTransactionStore reports one transaction's metadata as naming an
// expired block, as a history-expiry node does.
type expiredTransactionStore struct {
	*malformedHashStore
	expired []byte
}

func (s *expiredTransactionStore) GetTransactionByHash(
	hash []byte,
	txn types.Txn,
) (*models.Transaction, error) {
	if bytes.Equal(hash, s.expired) {
		return nil, fmt.Errorf("transaction metadata: %w", types.ErrHistoryExpired)
	}
	return s.malformedHashStore.GetTransactionByHash(hash, txn)
}
