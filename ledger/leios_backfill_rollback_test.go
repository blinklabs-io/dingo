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

package ledger

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// siblingOf returns a ranking block with b's slot, parent and certificate
// but another header hash: the block a competing producer makes in the slot.
func (f *leiosCertApplyFixture) siblingOf(
	b *dijkstra.DijkstraBlock,
) (*dijkstra.DijkstraBlock, *database.BlockIngestionResult) {
	t := f.t
	t.Helper()
	block := &dijkstra.DijkstraBlock{
		BlockHeader: dijkstraTestBlockHeader(
			b.BlockNumber(), b.SlotNumber(),
			lcommon.NewBlake2b256(b.PrevHash().Bytes()),
			lcommon.Blake2b256{}, 0,
		),
	}
	block.BlockHeader.Signature[0] = 1
	block.BlockHeader.LeiosHeaderExtension = []cbor.RawMessage{
		leiosTestRaw(t, true), cbor.RawMessage{0xf6},
	}
	block.BlockBody.LeiosCertificate = &dijkstra.DijkstraLeiosCertificate{
		Signers: []byte{0x80}, AggregatedSignature: make([]byte, 48),
	}
	block.BlockHeader.Body.BlockBodyHash = block.BlockBody.Hash()
	bodyCbor, err := block.BlockBody.MarshalCBOR()
	require.NoError(t, err)
	block.BlockHeader.Body.BlockBodySize = uint64(len(bodyCbor))
	blockCbor, err := block.MarshalCBOR()
	require.NoError(t, err)
	block.SetCbor(blockCbor)
	require.NotEqual(t, b.Hash(), block.Hash())
	offsets, err := database.NewBlockIndexer(
		block.SlotNumber(), block.Hash().Bytes(),
	).ComputeOffsets(blockCbor, block)
	require.NoError(t, err)
	return block, offsets
}

// applyParentTip makes the announcing block the live set's tip, as applying
// it would.
func (f *leiosCertApplyFixture) applyParentTip(
	parent *dijkstra.DijkstraBlock,
) ocommon.Point {
	point := ocommon.NewPoint(parent.SlotNumber(), parent.Hash().Bytes())
	f.ls.applyUtxoSet(&utxoSetBatch{
		tip: &point,
		nonces: []models.BlockNonce{{
			Hash:  parent.Hash().Bytes(),
			Slot:  parent.SlotNumber(),
			Nonce: bytes.Repeat([]byte{0x11}, 32),
		}},
	})
	return point
}

// rollBackTo truncates the chain to point and rolls the ledger back to it,
// in one metadata transaction as a fork switch does.
func (f *leiosCertApplyFixture) rollBackTo(point ocommon.Point) {
	t := f.t
	t.Helper()
	txn := f.db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		if _, _, err := f.db.TruncateAfterSlot(
			context.Background(), point, 0, txn,
		); err != nil {
			return err
		}
		f.ls.stageUtxoSetRollback(dbadapter.Txn(txn), point)
		return nil
	}))
}

// backfillEntry is the row the transaction-history backfill writes for the
// endorser block's transaction when it indexes the ranking block b.
func (f *leiosCertApplyFixture) backfillEntry(
	b *dijkstra.DijkstraBlock,
) []TxIndexEntry {
	return []TxIndexEntry{{
		Hash:      f.ebTx.Hash().Bytes(),
		BlockHash: b.Hash().Bytes(),
		Slot:      b.SlotNumber(),
		Type:      uint8(b.Era().Id),
		Valid:     true,
	}}
}

func (f *leiosCertApplyFixture) requireEndorserTxBlob() {
	f.t.Helper()
	_, err := f.ls.ledgerDB().ResolveTxCbor(nil, f.ebTx.Hash().Bytes())
	require.NoError(f.t, err, "endorser transaction body resolvable")
}

func (f *leiosCertApplyFixture) backfillWriter() TxIndexBackfillWriter {
	w, ok := f.ls.config.UtxoSet.(TxIndexBackfillWriter)
	require.True(f.t, ok, "live set takes the transaction-history backfill")
	return w
}

// TestTxBackfillAfterRollbackDoesNotBlockSiblingCertificate covers #7392: the
// transaction-history backfill reads ranking block A, which certifies an
// endorser block, the ledger rolls A back, and the backfill then merges the
// endorser transaction's row located at A. A sibling B certifying the same
// endorser block must still apply its transactions; a row left by the merge
// makes the ledger skip them as already applied and their outputs and bodies
// never appear.
func TestTxBackfillAfterRollbackDoesNotBlockSiblingCertificate(t *testing.T) {
	f := newLeiosCertApplyFixture(t)
	parent := f.announce()
	parentPoint := f.applyParentTip(parent)
	certA, offA, env := f.certifyingChild(parent)
	require.NoError(t, f.ls.ensureReferencedEndorserBlocks(
		t.Context(), []gledger.Block{certA},
	))
	require.NoError(t, f.process(certA, offA, env))
	f.requireEndorserEffects(true)
	w := f.backfillWriter()

	// The backfill reads its guard and the block before the rollback.
	guard, err := w.TxIndexBackfillGuard()
	require.NoError(t, err)
	f.rollBackTo(parentPoint)
	f.requireEndorserEffects(false)

	mergeErr := w.MergeTxIndexBackfill(
		f.backfillEntry(certA),
		TxIndexBackfillProgress{Cursor: 1},
		guard.RollbackSeq,
	)

	certB, offB := f.siblingOf(certA)
	require.NoError(t, f.ls.ensureReferencedEndorserBlocks(
		t.Context(), []gledger.Block{certB},
	))
	require.NoError(t, f.process(certB, offB, env))
	f.requireEndorserEffects(true)
	f.requireEndorserTxBlob()
	require.ErrorIs(t, mergeErr, ErrTxIndexBackfillStale)
}

// TestRollbackRemovesTxBackfillRowsOfOrphanedBlocks covers the other side of
// #7392: a backfill merge that commits before the rollback, for a block on a
// fork the chain index has switched to while the ledger still holds its old
// tip. The rollback must remove that row, or the ledger skips the endorser
// block's transactions when it applies a block certifying it.
func TestRollbackRemovesTxBackfillRowsOfOrphanedBlocks(t *testing.T) {
	f := newLeiosCertApplyFixture(t)
	parent := f.announce()
	parentPoint := f.applyParentTip(parent)
	certA, offA, env := f.certifyingChild(parent)
	require.NoError(t, f.ls.ensureReferencedEndorserBlocks(
		t.Context(), []gledger.Block{certA},
	))
	require.NoError(t, f.process(certA, offA, env))
	f.requireEndorserEffects(true)
	w := f.backfillWriter()

	// While A's live row stands the endorser transaction is indexed, so the
	// orphaned sibling's row lands once A is rolled back; the merge needs no
	// stale guard, since it commits before the rollback that follows it.
	certB, offB := f.siblingOf(certA)
	f.rollBackTo(parentPoint)
	guard, err := w.TxIndexBackfillGuard()
	require.NoError(t, err)
	require.NoError(t, w.MergeTxIndexBackfill(
		f.backfillEntry(certB),
		TxIndexBackfillProgress{Cursor: 1},
		guard.RollbackSeq,
	))
	// The switch to B's fork rolls the ledger back to the parent, with the
	// backfill row for B in place, before the ledger applies B.
	f.rollBackTo(parentPoint)

	require.NoError(t, f.ls.ensureReferencedEndorserBlocks(
		t.Context(), []gledger.Block{certB},
	))
	require.NoError(t, f.process(certB, offB, env))
	f.requireEndorserEffects(true)
	f.requireEndorserTxBlob()
}
