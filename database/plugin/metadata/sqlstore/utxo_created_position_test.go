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

package sqlstore

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// TestUtxoCreatedPositionFollowsProducerApplication checks that every write
// path keeps utxo.created_slot and created_block_index equal to the
// producer's application slot and block index, or to added_slot and 0 while
// the producer is unapplied: a new output, an imported output whose producer
// is applied later through either conflict repair, and an import that
// restamps added_slot.
func TestUtxoCreatedPositionFollowsProducerApplication(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	type position struct{ added, slot, blockIndex int64 }
	read := func(ctx context.Context, db queryer, utxo *models.Utxo) position {
		var p position
		require.NoError(t, db.QueryRowContext(ctx, `
SELECT added_slot, created_slot, created_block_index FROM utxo
WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)
  AND output_idx = ?`, utxo.TxId, utxo.OutputIdx,
		).Scan(&p.added, &p.slot, &p.blockIndex))
		return p
	}
	apply := func(
		ctx context.Context, db queryer, utxo *models.Utxo, slot, index int64,
	) {
		id := testutil.TransactionID(t, db, utxo.TxId)
		_, err := db.ExecContext(ctx, `
INSERT INTO applied_transaction (tx_id, slot, block_index, valid)
VALUES (?, ?, ?, TRUE)`, id, slot, index)
		require.NoError(t, err)
	}
	output := func(i uint64, addedSlot uint64) *models.Utxo {
		utxo := utxoInsertResultFixture(t, i)
		utxo.AddedSlot = addedSlot
		return utxo
	}
	require.NoError(t, store.withWriteTransaction(nil, func(db queryer, ctx context.Context) error {
		// Applied before its output is stored, as on the apply path.
		applied := output(1, 600)
		apply(ctx, db, applied, 600, 9)
		_, err := store.insertUtxoModelChecked(ctx, db, applied, true)
		require.NoError(t, err)
		require.Equal(t, position{600, 600, 9}, read(ctx, db, applied))

		// Imported at the anchor, then its producer is applied at an
		// earlier slot and replays the output through the batch insert.
		batched := output(2, 500)
		_, err = store.insertUtxoModelChecked(ctx, db, batched, true)
		require.NoError(t, err)
		require.Equal(t, position{500, 500, 0}, read(ctx, db, batched))
		apply(ctx, db, batched, 300, 7)
		_, err = store.insertUtxoModelsChecked(ctx, db, []*models.Utxo{
			output(2, 300), output(3, 300),
		}, true, nil)
		require.NoError(t, err)
		require.Equal(t, position{500, 300, 7}, read(ctx, db, batched))

		// The same through the single-row insert.
		single := output(4, 500)
		_, err = store.insertUtxoModelChecked(ctx, db, single, true)
		require.NoError(t, err)
		apply(ctx, db, single, 200, 4)
		_, err = store.insertUtxoModelChecked(ctx, db, output(4, 200), true)
		require.NoError(t, err)
		require.Equal(t, position{500, 200, 4}, read(ctx, db, single))

		// An import that restamps added_slot moves the position with it
		// while the producer is unapplied, and takes the application row's
		// once it is applied.
		unapplied := output(5, 500)
		_, err = store.insertUtxoModelChecked(ctx, db, unapplied, true)
		require.NoError(t, err)
		require.NoError(t, store.hydrateImportedUtxo(
			ctx, db, output(5, 250), true,
		))
		require.Equal(t, position{250, 250, 0}, read(ctx, db, unapplied))
		hydrated := output(6, 500)
		_, err = store.insertUtxoModelChecked(ctx, db, hydrated, true)
		require.NoError(t, err)
		apply(ctx, db, hydrated, 150, 2)
		require.NoError(t, store.hydrateImportedUtxo(
			ctx, db, output(6, 150), true,
		))
		require.Equal(t, position{150, 150, 2}, read(ctx, db, hydrated))
		return nil
	}))
}

// TestUtxoCreatedPositionFollowsApplicationWithoutOutputs checks the
// application row write when no output insert follows it, as in gap and
// metadata-only ingestion: an output imported before its producer was
// applied takes the producer's position when it is first applied, and the
// new position when it is applied again at another one.
func TestUtxoCreatedPositionFollowsApplicationWithoutOutputs(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	imported := utxoInsertResultFixture(t, 1)
	imported.AddedSlot = 500
	type position struct{ added, slot, blockIndex int64 }
	require.NoError(t, store.withWriteTransaction(nil, func(db queryer, ctx context.Context) error {
		read := func() position {
			var p position
			require.NoError(t, db.QueryRowContext(ctx, `
SELECT added_slot, created_slot, created_block_index FROM utxo
WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)
  AND output_idx = ?`, imported.TxId, imported.OutputIdx,
			).Scan(&p.added, &p.slot, &p.blockIndex))
			return p
		}
		apply := func(slot uint64, index uint32) {
			_, _, err := store.insertTransactionUnbatched(ctx, db,
				imported.TxId, nil, nil, slot, 0, "0", "0", "0", index, true, nil,
			)
			require.NoError(t, err)
		}
		_, err := store.insertUtxoModelChecked(ctx, db, imported, true)
		require.NoError(t, err)
		require.Equal(t, position{500, 500, 0}, read())
		apply(300, 2)
		require.Equal(t, position{500, 300, 2}, read())
		apply(320, 5)
		require.Equal(t, position{500, 320, 5}, read())
		return nil
	}))
}
