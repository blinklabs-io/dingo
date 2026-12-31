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
	"errors"
	"io"
	"log/slog"
	"math/big"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/leiosdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// leiosApplyTestProducerTx builds a Dijkstra endorser transaction with no
// inputs that produces two enterprise (payment-only) outputs, so later
// transactions have live UTxOs to consume.
func leiosApplyTestProducerTx(
	t *testing.T,
	seed byte,
) (cbor.RawMessage, lcommon.Transaction) {
	t.Helper()
	addr := append([]byte{0x60}, bytes.Repeat([]byte{seed}, 28)...)
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{}},
		1: []any{
			map[uint]any{0: addr, 1: uint64(1_000_000)},
			map[uint]any{0: addr, 1: uint64(2_000_000)},
		},
		2: uint64(200_000),
	})
	require.NoError(t, err)
	return leiosApplyTestTxFromBody(t, bodyCbor)
}

// leiosApplyTestSpendingTx builds a Dijkstra endorser transaction consuming
// inTxId#inIdx and producing a single output.
func leiosApplyTestSpendingTx(
	t *testing.T,
	seed byte,
	inTxId []byte,
	inIdx uint64,
) (cbor.RawMessage, lcommon.Transaction) {
	t.Helper()
	addr := append([]byte{0x60}, bytes.Repeat([]byte{seed}, 28)...)
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{[]any{inTxId, inIdx}}},
		1: []any{map[uint]any{0: addr, 1: uint64(500_000)}},
		// A distinct fee per seed keeps the transaction hashes distinct.
		2: uint64(200_000) + uint64(seed),
	})
	require.NoError(t, err)
	return leiosApplyTestTxFromBody(t, bodyCbor)
}

func leiosApplyTestSeedKeyUtxo(
	t *testing.T,
	db *database.Database,
	seed byte,
	amount uint64,
) []byte {
	t.Helper()
	txID := bytes.Repeat([]byte{seed}, lcommon.Blake2b256Size)
	address := append([]byte{0x60}, pathSignerHash()...)
	outputCbor, err := cbor.Encode(map[uint]any{
		0: address,
		1: amount,
	})
	require.NoError(t, err)
	fxSeedOutput(t, db, txID, 0, 1, outputCbor)
	return txID
}

func leiosApplyTestSignedSpendingTx(
	t *testing.T,
	seed byte,
	inTxID []byte,
	inIdx uint64,
	inAmount uint64,
) (cbor.RawMessage, lcommon.Transaction) {
	t.Helper()
	fee := uint64(200_000) + uint64(seed)
	require.Greater(t, inAmount, fee)
	address := append([]byte{0x60}, pathSignerHash()...)
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{[]any{inTxID, inIdx}}},
		1: []any{map[uint]any{0: address, 1: inAmount - fee}},
		2: fee,
	})
	require.NoError(t, err)
	txCbor, err := cbor.Encode([]any{
		cbor.RawMessage(bodyCbor),
		pathSignedWitnesses(pathSigner(), lcommon.Blake2b256Hash(bodyCbor)),
		nil,
		true,
	})
	require.NoError(t, err)
	tx, err := safedecode.DijkstraBlockTransaction(txCbor)
	require.NoError(t, err)
	return cbor.RawMessage(txCbor), tx
}

func leiosApplyTestTxFromBody(
	t *testing.T,
	bodyCbor []byte,
) (cbor.RawMessage, lcommon.Transaction) {
	t.Helper()
	txCbor, err := cbor.Encode([]any{
		cbor.RawMessage(bodyCbor),
		map[uint]any{},
		nil,
		true,
	})
	require.NoError(t, err)
	tx, err := safedecode.DijkstraBlockTransaction(txCbor)
	require.NoError(t, err)
	return cbor.RawMessage(txCbor), tx
}

func TestBuildEndorserBlockBlobIndexesDijkstraBatchLevels(t *testing.T) {
	t.Parallel()

	tx := &dijkstra.DijkstraTransaction{
		Body: dijkstra.DijkstraTransactionBody{
			TxSubTransactions: cbor.NewSetType(
				[]dijkstra.DijkstraSubTransaction{{
					Body: dijkstra.DijkstraSubTransactionBody{},
				}},
				true,
			),
		},
		TxIsValid: true,
	}
	standalone, err := tx.MarshalCBOR()
	require.NoError(t, err)
	var parts []cbor.RawMessage
	_, err = cbor.Decode(standalone, &parts)
	require.NoError(t, err)
	txCbor, err := cbor.Encode(append(parts, cbor.RawMessage{0xf5}))
	require.NoError(t, err)
	decoded, err := safedecode.DijkstraBlockTransaction(txCbor)
	require.NoError(t, err)
	tx = decoded.(*dijkstra.DijkstraTransaction)
	_, elems, err := decodeEndorserTxEnvelope(txCbor)
	require.NoError(t, err)
	levels := TransactionLevelsForApply(tx)
	require.Len(t, levels, 2)
	subBodies := tx.Body.TxSubTransactions.Items()
	require.Len(t, subBodies, 1)

	blob, offsets, err := buildEndorserBlockBlob(
		[]lcommon.Transaction{tx},
		[][]byte{[]byte(elems[0])},
		42,
		[32]byte(bytes.Repeat([]byte{0x42}, 32)),
	)
	require.NoError(t, err)
	require.Len(t, offsets.TxOffsets, len(levels))
	// Each stored range must be the body its key hashes, as BlockIndexer
	// records: the sub-transaction body, then the enclosing body element
	// rather than the whole [body, witnesses, isValid, aux] array.
	want := [][]byte{subBodies[0].Body.Cbor(), []byte(elems[0])}
	for idx, level := range levels {
		var hash [32]byte
		copy(hash[:], level.Hash().Bytes())
		offset, ok := offsets.TxOffsets[hash]
		require.True(t, ok)
		end := uint64(offset.ByteOffset) + uint64(offset.ByteLength)
		require.LessOrEqual(t, end, uint64(len(blob)))
		stored := blob[offset.ByteOffset:end]
		require.Equal(t, want[idx], stored, "level %d body range", idx)
		require.Equal(t, level.Hash(), lcommon.Blake2b256Hash(stored))
	}
	var enclosing [32]byte
	copy(enclosing[:], tx.Hash().Bytes())
	offset := offsets.TxOffsets[enclosing]
	body, err := dijkstra.NewDijkstraTransactionBodyFromCbor(
		blob[offset.ByteOffset : offset.ByteOffset+offset.ByteLength],
	)
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), body.Id())

	backing, backingOffsets, err := buildEndorserBlockTransactionBacking(
		[]lcommon.Transaction{tx},
		[][]byte{[]byte(elems[0])},
		[]cbor.RawMessage{txCbor},
		42,
		[32]byte(bytes.Repeat([]byte{0x42}, 32)),
	)
	require.NoError(t, err)
	for idx, level := range levels {
		var hash [32]byte
		copy(hash[:], level.Hash().Bytes())
		offset := backingOffsets.TxOffsets[hash]
		end := offset.ByteOffset + offset.ByteLength
		require.Equal(
			t, want[idx], backing[offset.ByteOffset:end],
			"backing level %d body range", idx,
		)
	}
}

func TestBuildEndorserBlockTransactionBackingUsesRawListBytes(t *testing.T) {
	t.Parallel()
	raw, body, tx := leiosApplyTestTx(t, 1)
	rawTxs := []cbor.RawMessage{raw}
	backing, offsets, err := buildEndorserBlockTransactionBacking(
		[]lcommon.Transaction{tx},
		[][]byte{body},
		rawTxs,
		42,
		[32]byte(bytes.Repeat([]byte{0x42}, 32)),
	)
	require.NoError(t, err)
	wantBacking, err := cbor.Encode(rawTxs)
	require.NoError(t, err)
	require.Equal(t, wantBacking, backing)

	var txHash [32]byte
	copy(txHash[:], tx.Hash().Bytes())
	txOffset := offsets.TxOffsets[txHash]
	require.Equal(
		t,
		body,
		backing[txOffset.ByteOffset:txOffset.ByteOffset+txOffset.ByteLength],
	)
	for _, produced := range tx.Produced() {
		offset := offsets.UtxoOffsets[database.UtxoRef{
			TxId:      txHash,
			OutputIdx: produced.Id.Index(),
		}]
		require.Equal(
			t,
			produced.Output.Cbor(),
			backing[offset.ByteOffset:offset.ByteOffset+offset.ByteLength],
		)
	}
}

// leiosApplyTestApplyEndorserBlock applies one endorser block in its own
// database transaction, mirroring how ledgerProcessBlock applies the certified
// closure ahead of the ranking block's own transactions.
func leiosApplyTestApplyEndorserBlock(
	t *testing.T,
	ls *LedgerState,
	db *database.Database,
	rbPoint ocommon.Point,
	rbBlockNumber uint64,
	ebSlot uint64,
	ebHash []byte,
	rawTxs ...cbor.RawMessage,
) (int, error) {
	t.Helper()
	applied := -1
	txn := db.Transaction(context.Background(), true)
	err := txn.Do(func(txn *database.Txn) error {
		var err error
		applied, _, _, err = ls.applyEndorserBlock(
			context.Background(),
			txn,
			rbPoint,
			rbBlockNumber,
			ebSlot,
			ebHash,
			rawTxs,
		)
		return err
	})
	return applied, err
}

// The Musashi/Haskell-conformant closure apply folds a certified endorser
// block's transactions onto the ledger without validation, mirroring the
// reference ledger's applyLeiosClosure (ruleApplyTxValidation ValidateNone in
// Ouroboros.Consensus.Shelley.Ledger.Leios). Two certified endorser blocks may
// therefore name the same input across blocks: for the reference the second
// consume is Map.delete on a missing key -- a no-op -- and the transaction's
// produced outputs are still added.
//
// This is the wedge reported as ("UTxO already spent" while
// applying the certified endorser block at ranking-block slot 1864040): the
// failing apply is the endorser block's, and the conflict is between two
// *different* certified transactions, so no transaction-hash dedup can address
// it. applyEndorserBlock selects the tolerance through
// LedgerDelta.skipConsumedInputRecovery, and the live UTxO set's apply leaves
// the absent input a no-op.
func TestApplyEndorserBlockHaskellPathToleratesCrossEndorserDoubleConsume(
	t *testing.T,
) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	enableLeiosApplyInputValidation(ls)
	rawProducer, producerTx := leiosApplyTestProducerTx(t, 0xa1)
	require.Len(t, producerTx.Produced(), 2)
	producerHash := producerTx.Hash().Bytes()
	rawFirst, firstTx := leiosApplyTestSpendingTx(t, 0xb1, producerHash, 0)
	rawSecond, secondTx := leiosApplyTestSpendingTx(t, 0xb2, producerHash, 0)
	require.NotEqual(
		t,
		firstTx.Hash(),
		secondTx.Hash(),
		"the double-consume must come from two distinct transactions",
	)

	producerPoint := leiosApplyTestRankingPoint(0x11)
	firstPoint := leiosApplyTestRankingPoint(0x12)
	secondPoint := leiosApplyTestRankingPoint(0x13)

	applied, err := leiosApplyTestApplyEndorserBlock(
		t, ls, db, producerPoint, 1, 900, leiosApplyTestEbHash(0xa2),
		rawProducer,
	)
	require.NoError(t, err)
	require.Equal(t, 1, applied)

	applied, err = leiosApplyTestApplyEndorserBlock(
		t, ls, db, firstPoint, 2, 901, leiosApplyTestEbHash(0xb3),
		rawFirst,
	)
	require.NoError(t, err)
	require.Equal(t, 1, applied)
	requireSpentAt(
		t, ls, producerHash, 0,
		ocommon.Point{Slot: firstPoint.Slot - 1},
		ocommon.Point{Slot: firstPoint.Slot},
	)

	// The second certified endorser block re-consumes the same input. The
	// closure apply must fold it on instead of failing with ErrUtxoConflict.
	applied, err = leiosApplyTestApplyEndorserBlock(
		t, ls, db, secondPoint, 3, 902, leiosApplyTestEbHash(0xb4),
		rawSecond,
	)
	require.NoError(t, err)
	require.Equal(t, 1, applied)

	// The contested input stays consumed by the first certified transaction,
	// at the ranking-block slot that applied it.
	requireSpentAt(
		t, ls, producerHash, 0,
		ocommon.Point{Slot: firstPoint.Slot - 1},
		ocommon.Point{Slot: firstPoint.Slot},
	)

	// Absence case: the second transaction is present in the endorser block
	// and in no ranking block, so it must still be applied -- its row is
	// recorded and its produced output is live at its ranking block's slot.
	stored := requireLeiosApplyTestApplied(t, ls, secondTx.Hash().Bytes())
	require.Equal(t, secondPoint.Slot, stored.Slot)
	require.True(t, outputLiveIn(t, ls, secondTx.Hash().Bytes(), 0))
	requireCreatedAt(
		t, ls, secondTx.Hash().Bytes(), 0,
		ocommon.Point{Slot: secondPoint.Slot - 1},
		ocommon.Point{Slot: secondPoint.Slot},
	)
}

func enableLeiosApplyInputValidation(ls *LedgerState) {
	validateInputs := func(
		tx lcommon.Transaction,
		_ uint64,
		state lcommon.LedgerState,
		_ lcommon.ProtocolParameters,
	) error {
		for _, input := range tx.Consumed() {
			if _, err := state.UtxoById(input); err != nil {
				return err
			}
		}
		return nil
	}
	ls.currentEra.ValidateTxFunc = validateInputs
	ls.activeEras[0].ValidateTxFunc = validateInputs
	ls.publishSnapshotsLocked()
}

func TestApplyEndorserBlockRejectsSameClosureDoubleConsume(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	enableLeiosApplyInputValidation(ls)
	rawProducer, producerTx := leiosApplyTestProducerTx(t, 0xc1)
	producerHash := producerTx.Hash().Bytes()
	rawFirst, firstTx := leiosApplyTestSpendingTx(t, 0xc2, producerHash, 0)
	rawSecond, secondTx := leiosApplyTestSpendingTx(t, 0xc3, producerHash, 0)

	_, err := leiosApplyTestApplyEndorserBlock(
		t, ls, db, leiosApplyTestRankingPoint(0x21), 1, 910,
		leiosApplyTestEbHash(0xc4), rawProducer,
	)
	require.NoError(t, err)
	_, err = leiosApplyTestApplyEndorserBlock(
		t, ls, db, leiosApplyTestRankingPoint(0x22), 2, 911,
		leiosApplyTestEbHash(0xc5), rawFirst, rawSecond,
	)
	require.ErrorIs(t, err, ErrUtxoAlreadyConsumed)
	require.NotErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
	require.True(t, outputLiveIn(t, ls, producerHash, 0))
	for _, tx := range []lcommon.Transaction{firstTx, secondTx} {
		stored, getErr := ls.ledgerDB().GetTransactionByHash(t.Context(), tx.Hash().Bytes(), nil)
		require.NoError(t, getErr)
		require.Nil(t, stored)
	}
}

// An endorser block is validated against the ledger state its announcing
// ranking block leaves. An input consumed at or before that block is gone. One
// consumed by a later block, as when a certified closure is committed while the
// announcing block is still the ledger tip, was live in that state.
func TestLeiosAnnouncementValidationSeesAnnouncingBlockState(t *testing.T) {
	t.Parallel()

	const announcingSlot = uint64(10_100)
	for _, tc := range []struct {
		name      string
		spendSlot uint64
		spent     bool
	}{
		{name: "consumed before", spendSlot: announcingSlot - 1, spent: true},
		{name: "consumed by it", spendSlot: announcingSlot, spent: true},
		{name: "consumed after", spendSlot: announcingSlot + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ls, db := newLeiosApplyTestLedger(t)
			enableLeiosApplyBadInputsValidation(ls)
			rawProducer, producerTx := leiosApplyTestProducerTx(t, 0xd1)
			producerHash := producerTx.Hash().Bytes()
			rawFirst, _ := leiosApplyTestSpendingTx(t, 0xd2, producerHash, 0)
			rawSecond, _ := leiosApplyTestSpendingTx(t, 0xd3, producerHash, 0)

			_, err := leiosApplyTestApplyEndorserBlock(
				t, ls, db, leiosApplyTestRankingPoint(0x31), 1, 920,
				leiosApplyTestEbHash(0xd4), rawProducer,
			)
			require.NoError(t, err)
			spendPoint := leiosApplyTestRankingPoint(0x32)
			spendPoint.Slot = tc.spendSlot
			_, err = leiosApplyTestApplyEndorserBlock(
				t, ls, db, spendPoint, 2, 921,
				leiosApplyTestEbHash(0xd5), rawFirst,
			)
			require.NoError(t, err)

			header := &dijkstra.DijkstraBlockHeader{
				BabbageBlockHeader: babbage.BabbageBlockHeader{
					Body: babbage.BabbageBlockHeaderBody{
						BlockNumber: 3,
						Slot:        announcingSlot,
						PrevHash: lcommon.NewBlake2b256(
							bytes.Repeat([]byte{0xd6}, lcommon.Blake2b256Size),
						),
						ProtoVersion: babbage.BabbageProtoVersion{
							Major: dijkstra.MinProtocolVersionDijkstra,
						},
					},
				},
			}
			ls.currentTip = ochainsync.Tip{
				Point: ocommon.NewPoint(
					announcingSlot, header.Hash().Bytes(),
				),
				BlockNumber: 3,
			}
			ls.publishSnapshotsLocked()

			err = ls.ValidateLeiosEndorserBlockTransactions(
				t.Context(),
				header,
				LeiosEndorserBlockBasisHash(header),
				[][]byte{rawSecond},
			)
			if tc.spent {
				var badInputs shelley.BadInputsUtxoError
				require.ErrorAs(
					t, err, &badInputs,
					"an input already consumed must be rejected",
				)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestApplyEndorserBlockKeepsProtocolParamFaultRetryable(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	ls.currentEra = eras.DijkstraEraDesc
	ls.activeEras = []eras.EraDesc{eras.DijkstraEraDesc}
	ls.currentPParams = &conway.ConwayProtocolParameters{}
	ls.publishSnapshotsLocked()
	rawTx, _ := leiosApplyTestProducerTx(t, 0xe1)

	_, err := leiosApplyTestApplyEndorserBlock(
		t, ls, db, leiosApplyTestRankingPoint(0x41), 1, 930,
		leiosApplyTestEbHash(0xe2), rawTx,
	)
	require.ErrorIs(t, err, eras.ErrIncompatibleProtocolParams)
	var validationErr *leiosEndorserBlockValidationError
	require.NotErrorAs(t, err, &validationErr)
}

// A ranking block's own transactions are validated before a delta with the
// closure options off applies them (ledger/state.go). Absence case for the
// closure tolerance: a transaction present only in the ranking block passes
// validation and consumes its input, and a ranking-block transaction that
// re-consumes an input an earlier certified endorser-block transaction
// already spent fails BadInputsUTxO and is never applied.
func TestRankingBlockRejectsAnInputACertifiedClosureSpent(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	enableLeiosApplyBadInputsValidation(ls)
	rawProducer, producerTx := leiosApplyTestProducerTx(t, 0xe1)
	producerHash := producerTx.Hash().Bytes()
	rawClosure, _ := leiosApplyTestSpendingTx(t, 0xf1, producerHash, 0)
	// Spends the producer's second (still live) output.
	rawRankingOnly, rankingOnlyTx := leiosApplyTestSpendingTx(
		t, 0xf2, producerHash, 1,
	)
	// Re-spends the output the certified closure already consumed.
	rawConflict, conflictTx := leiosApplyTestSpendingTx(
		t, 0xf3, producerHash, 0,
	)

	closurePoint := leiosApplyTestRankingPoint(0x31)
	_, err := leiosApplyTestApplyEndorserBlock(
		t, ls, db, leiosApplyTestRankingPoint(0x30), 1, 920,
		leiosApplyTestEbHash(0xe2), rawProducer,
	)
	require.NoError(t, err)
	_, err = leiosApplyTestApplyEndorserBlock(
		t, ls, db, closurePoint, 2, 921, leiosApplyTestEbHash(0xf4),
		rawClosure,
	)
	require.NoError(t, err)

	// A transaction present only in the ranking block validates and applies.
	require.NoError(t, ls.ValidateTx(rankingOnlyTx))
	rankingPoint := leiosApplyTestRankingPoint(0x32)
	require.NoError(t, leiosApplyTestApplyRankingDelta(
		t, ls, db, rankingPoint, 3, rawRankingOnly, rankingOnlyTx,
	))
	requireSpentAt(
		t, ls, producerHash, 1,
		ocommon.Point{Slot: rankingPoint.Slot - 1},
		ocommon.Point{Slot: rankingPoint.Slot},
	)

	// A ranking-block transaction re-consuming the closure's input is a
	// double spend, which validation rejects before anything applies it.
	err = ls.ValidateTx(conflictTx)
	var badInputs shelley.BadInputsUtxoError
	require.ErrorAs(t, err, &badInputs)
	require.Len(t, badInputs.Inputs, 1)
	require.Equal(t, producerHash, badInputs.Inputs[0].Id().Bytes())
	require.Equal(t, uint32(0), badInputs.Inputs[0].Index())
	requireSpentAt(
		t, ls, producerHash, 0,
		ocommon.Point{Slot: closurePoint.Slot - 1},
		ocommon.Point{Slot: closurePoint.Slot},
	)
	applied, err := ls.ExistingTransactionHashes(
		t.Context(), [][]byte{conflictTx.Hash().Bytes()},
	)
	require.NoError(t, err)
	require.Empty(t, applied)
	// Applied without validation, the spend of the absent input is a no-op.
	require.NoError(t, leiosApplyTestApplyRankingDelta(
		t, ls, db, leiosApplyTestRankingPoint(0x33), 4, rawConflict,
		conflictTx,
	))
	requireSpentAt(
		t, ls, producerHash, 0,
		ocommon.Point{Slot: closurePoint.Slot - 1},
		ocommon.Point{Slot: closurePoint.Slot},
	)
}

// A validated ranking block whose own transaction spends an input a certified
// closure already consumed is an invalid block: ledgerProcessBlock rejects the
// transaction with BadInputsUTxO before its delta applies it.
func TestRankingBlockApplyRejectsAnInputACertifiedClosureSpent(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	enableLeiosApplyBadInputsValidation(ls)
	rawProducer, producerTx := leiosApplyTestProducerTx(t, 0xe5)
	producerHash := producerTx.Hash().Bytes()
	rawClosure, _ := leiosApplyTestSpendingTx(t, 0xf5, producerHash, 0)
	_, conflictTx := leiosApplyTestSpendingTx(t, 0xf6, producerHash, 0)

	closurePoint := leiosApplyTestRankingPoint(0x35)
	_, err := leiosApplyTestApplyEndorserBlock(
		t, ls, db, leiosApplyTestRankingPoint(0x34), 1, 920,
		leiosApplyTestEbHash(0xe6), rawProducer,
	)
	require.NoError(t, err)
	_, err = leiosApplyTestApplyEndorserBlock(
		t, ls, db, closurePoint, 2, 921, leiosApplyTestEbHash(0xf7),
		rawClosure,
	)
	require.NoError(t, err)

	// The full Dijkstra descriptor, so the header's protocol version is
	// within the node's enabled eras.
	dijkstraEra := eras.DijkstraEraDesc
	dijkstraEra.ValidateTxFunc = shelley.UtxoValidateBadInputsUtxo
	ls.currentEra = dijkstraEra
	ls.activeEras = []eras.EraDesc{dijkstraEra}
	nodeConfig := newTestShelleyGenesisCfg(t)
	nodeConfig.ShelleyGenesis().NetworkId = "Testnet"
	ls.config.CardanoNodeConfig = nodeConfig
	ls.publishSnapshotsLocked()
	rankingPoint := leiosApplyTestRankingPoint(0x36)
	block := &validityOutcomeTestBlock{
		header: &dijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber: 3,
					Slot:        rankingPoint.Slot,
					ProtoVersion: babbage.BabbageProtoVersion{
						Major: dijkstra.MinProtocolVersionDijkstra,
					},
				},
			},
		},
		txs: []lcommon.Transaction{conflictTx},
		era: dijkstra.EraDijkstra,
	}
	pparams := &dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: dijkstra.MinProtocolVersionDijkstra,
			},
			MaxBlockBodySize:   100_000,
			MaxBlockHeaderSize: 100_000,
		},
	}
	err = db.Transaction(context.Background(), true).
		Do(func(txn *database.Txn) error {
			_, err := ls.ledgerProcessBlock(
				context.Background(),
				txn,
				rankingPoint,
				block,
				true,
				false,
				false,
				nil,
				envelopeParent{origin: true},
				nil,
				ls.currentEra,
				pparams,
				nil,
				0,
				0,
				false,
			)
			return err
		})
	var invalid *txValidationError
	require.ErrorAs(t, err, &invalid)
	require.Equal(t, conflictTx.Hash().Bytes(), invalid.TxHash)
	var badInputs shelley.BadInputsUtxoError
	require.ErrorAs(t, err, &badInputs)
	require.Len(t, badInputs.Inputs, 1)
	require.Equal(t, producerHash, badInputs.Inputs[0].Id().Bytes())
	require.Equal(t, uint32(0), badInputs.Inputs[0].Index())
	requireSpentAt(
		t, ls, producerHash, 0,
		ocommon.Point{Slot: closurePoint.Slot - 1},
		ocommon.Point{Slot: closurePoint.Slot},
	)
	applied, err := ls.ExistingTransactionHashes(
		t.Context(), [][]byte{conflictTx.Hash().Bytes()},
	)
	require.NoError(t, err)
	require.Empty(t, applied)
}

// enableLeiosApplyBadInputsValidation validates transactions with the
// BadInputsUTxO rule alone.
func enableLeiosApplyBadInputsValidation(ls *LedgerState) {
	ls.currentEra.ValidateTxFunc = shelley.UtxoValidateBadInputsUtxo
	ls.activeEras[0].ValidateTxFunc = shelley.UtxoValidateBadInputsUtxo
	ls.publishSnapshotsLocked()
}

// leiosApplyTestApplyRankingDelta applies one transaction as a ranking-block
// delta, the way ledgerProcessBlock applies a block's own transactions: the
// closure options (skipConsumedInputRecovery) stay off. Ranking-block deltas
// normally take their offsets from database.BlockIndexer.ComputeOffsets over
// the block CBOR; the endorser-blob builder is reused here because the
// consumed-input path only requires that an offset exists for the transaction
// and each produced output.
func leiosApplyTestApplyRankingDelta(
	t *testing.T,
	ls *LedgerState,
	db *database.Database,
	rbPoint ocommon.Point,
	rbBlockNumber uint64,
	rawTx cbor.RawMessage,
	tx lcommon.Transaction,
) error {
	t.Helper()
	var elems []cbor.RawMessage
	_, err := cbor.Decode([]byte(rawTx), &elems)
	require.NoError(t, err)
	var ebHash [lcommon.Blake2b256Size]byte
	copy(ebHash[:], leiosApplyTestEbHash(0x00))
	_, offsets, err := buildEndorserBlockBlob(
		[]lcommon.Transaction{tx},
		// elems holds the decoded array of the caller-built rawTx, which the
		// require.NoError above proves decoded, so index 0 exists.
		//nolint:nilaway // rawTx decodes to a non-empty CBOR array
		[][]byte{[]byte(elems[0])},
		rbPoint.Slot,
		ebHash,
	)
	require.NoError(t, err)
	txn := db.Transaction(context.Background(), true)
	return txn.Do(func(txn *database.Txn) error {
		delta := NewLedgerDelta(
			rbPoint,
			uint(dijkstra.EraIdDijkstra),
			rbBlockNumber,
		)
		defer delta.Release()
		delta.Offsets = offsets
		delta.addTransaction(tx, 0)
		return delta.applyWithoutRecordingDonations(
			context.Background(),
			ls,
			txn,
		)
	})
}

func newLeiosApplyTestLedger(
	t *testing.T,
) (*LedgerState, *database.Database) {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	attachTestLiveSet(t, ls)
	initializeLeiosApplyTestState(ls)
	return ls, db
}

func initializeLeiosApplyTestState(ls *LedgerState) {
	ls.currentPParams = &dijkstra.DijkstraProtocolParameters{
		MaxEndorserBlockTxsSize:        1_000_000,
		MaxEndorserBlockReferencesSize: 100_000,
		MaxEndorserBlockExUnits: lcommon.ExUnits{
			Memory: 50_000_000, Steps: 50_000_000,
		},
		MaxRefScriptSizePerEndorserBlock: 1_000_000,
	}
	ls.activeEras = []eras.EraDesc{{Id: dijkstra.EraIdDijkstra}}
	ls.currentEra = eras.EraDesc{Id: dijkstra.EraIdDijkstra}
	ls.currentEpoch = models.Epoch{
		EpochId:       0,
		StartSlot:     0,
		SlotLength:    1,
		LengthInSlots: 20_000,
		EraId:         dijkstra.EraIdDijkstra,
	}
	ls.metrics.init(prometheus.NewRegistry())
	ls.publishSnapshotsLocked()
}

func leiosApplyTestTx(
	t *testing.T,
	seed byte,
) (cbor.RawMessage, []byte, lcommon.Transaction) {
	t.Helper()
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{[]any{bytes.Repeat([]byte{seed}, 32), uint64(0)}}},
		1: []any{[]any{append([]byte{0x61}, make([]byte, 28)...), uint64(1000000)}},
		2: 200_000 + uint64(seed),
	})
	require.NoError(t, err)
	txCbor, err := cbor.Encode([]any{
		cbor.RawMessage(bodyCbor),
		map[uint]any{},
		nil,
		true,
	})
	require.NoError(t, err)
	tx, err := safedecode.DijkstraBlockTransaction(txCbor)
	require.NoError(t, err)
	return cbor.RawMessage(txCbor), bodyCbor, tx
}

func leiosApplyTestEbHash(seed byte) []byte {
	return bytes.Repeat([]byte{seed}, lcommon.Blake2b256Size)
}

func leiosApplyTestRankingPoint(seed byte) ocommon.Point {
	return ocommon.Point{
		Slot: 10_000 + uint64(seed),
		Hash: bytes.Repeat([]byte{seed}, lcommon.Blake2b256Size),
	}
}

// requireLeiosApplyTestTxCount counts the transactions the ledger's
// transaction index holds. Every fixture applies past slot 0.
func requireLeiosApplyTestTxCount(
	t *testing.T,
	ls *LedgerState,
	want int,
) {
	t.Helper()
	hashes, err := ls.TxHashesAfterSlot(nil, 0)
	require.NoError(t, err)
	require.Len(t, hashes, want)
}

// requireLeiosApplyTestApplied returns where the ledger applied the
// transaction with hash, failing when it applied none.
func requireLeiosApplyTestApplied(
	t *testing.T,
	ls *LedgerState,
	hash []byte,
) *models.Transaction {
	t.Helper()
	tx, err := ls.ledgerDB().GetTransactionByHash(t.Context(), hash, nil)
	require.NoError(t, err)
	require.NotNil(t, tx, "the transaction was not applied")
	return tx
}

func requireLeiosApplyTestEndorserBacking(
	t *testing.T,
	db *database.Database,
	slot uint64,
	hash []byte,
	rawTxs []cbor.RawMessage,
) {
	t.Helper()
	store, err := db.LeiosDB()
	require.NoError(t, err)
	got, err := store.GetClosure(leiosdb.Ref{Slot: slot, Hash: hash})
	require.NoError(t, err)
	want, err := cbor.Encode(rawTxs)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestApplyEndorserBlockAppliesTransaction(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	rawTx, _, tx := leiosApplyTestTx(t, 0x01)

	const ebSlot = uint64(200)
	ebHash := leiosApplyTestEbHash(0x22)
	applied := -1
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		var err error
		applied, _, _, err = ls.applyEndorserBlock(
			context.Background(),
			txn,
			leiosApplyTestRankingPoint(0x33),
			1,
			ebSlot,
			ebHash,
			[]cbor.RawMessage{rawTx},
		)
		return err
	}))

	require.Equal(t, 1, applied)
	requireLeiosApplyTestTxCount(t, ls, 1)
	requireLeiosApplyTestEndorserBacking(
		t, db, ebSlot, ebHash, []cbor.RawMessage{rawTx},
	)
	// The transaction is recorded under the ranking block's point.
	requireLeiosApplyTestApplied(t, ls, tx.Hash().Bytes())
}

func TestApplyEndorserBlockPreservesStandaloneBacking(t *testing.T) {
	t.Parallel()
	ls, db := newLeiosApplyTestLedger(t)
	rawTx, bodyCbor, tx := leiosApplyTestTx(t, 0x18)
	const ebSlot = uint64(218)
	ebHash := leiosApplyTestEbHash(0x28)
	var hash [lcommon.Blake2b256Size]byte
	copy(hash[:], ebHash)
	standalone, _, err := buildEndorserBlockBlob(
		[]lcommon.Transaction{tx}, [][]byte{bodyCbor}, ebSlot, hash,
	)
	require.NoError(t, err)
	require.NoError(t, db.PutLeiosClosure(ebSlot, ebHash, standalone))

	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		_, _, _, err := ls.applyEndorserBlock(
			context.Background(),
			txn,
			leiosApplyTestRankingPoint(0x38),
			1,
			ebSlot,
			ebHash,
			[]cbor.RawMessage{rawTx},
		)
		return err
	}))
	store, err := db.LeiosDB()
	require.NoError(t, err)
	got, err := store.GetClosure(leiosdb.Ref{Slot: ebSlot, Hash: ebHash})
	require.NoError(t, err)
	require.Equal(t, standalone, got)
}

func TestApplyEndorserBlockAppliesMultipleTransactions(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	rawTx1, _, _ := leiosApplyTestTx(t, 0x02)
	rawTx2, _, _ := leiosApplyTestTx(t, 0x03)

	const ebSlot = uint64(300)
	ebHash := leiosApplyTestEbHash(0x44)
	applied := -1
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		var err error
		applied, _, _, err = ls.applyEndorserBlock(
			context.Background(),
			txn,
			leiosApplyTestRankingPoint(0x55),
			1,
			ebSlot,
			ebHash,
			[]cbor.RawMessage{rawTx1, rawTx2},
		)
		return err
	}))

	require.Equal(t, 2, applied)
	requireLeiosApplyTestTxCount(t, ls, 2)
	requireLeiosApplyTestEndorserBacking(
		t, db, ebSlot, ebHash, []cbor.RawMessage{rawTx1, rawTx2},
	)
}

func TestApplyEndorserBlockDeduplicatesTransactions(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	rawTx1, _, _ := leiosApplyTestTx(t, 0x04)
	rawTx2, _, _ := leiosApplyTestTx(t, 0x05)

	appliedFirst := -1
	appliedSameTxnDuplicate := -1
	appliedSecondUnique := -1
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		var err error
		appliedFirst, _, _, err = ls.applyEndorserBlock(
			context.Background(),
			txn,
			leiosApplyTestRankingPoint(0x81),
			1,
			500,
			leiosApplyTestEbHash(0x82),
			[]cbor.RawMessage{rawTx1, rawTx1},
		)
		if err != nil {
			return err
		}
		appliedSameTxnDuplicate, _, _, err = ls.applyEndorserBlock(
			context.Background(),
			txn,
			leiosApplyTestRankingPoint(0x83),
			2,
			501,
			leiosApplyTestEbHash(0x84),
			[]cbor.RawMessage{rawTx1},
		)
		if err != nil {
			return err
		}
		appliedSecondUnique, _, _, err = ls.applyEndorserBlock(
			context.Background(),
			txn,
			leiosApplyTestRankingPoint(0x85),
			3,
			502,
			leiosApplyTestEbHash(0x86),
			[]cbor.RawMessage{rawTx2},
		)
		return err
	}))

	require.Equal(t, 1, appliedFirst)
	require.Equal(t, 0, appliedSameTxnDuplicate)
	require.Equal(t, 1, appliedSecondUnique)
	requireLeiosApplyTestTxCount(t, ls, 2)
	// The backing is served whole, so it keeps the repeated transaction; only
	// its ledger effects are recorded once.
	requireLeiosApplyTestEndorserBacking(
		t,
		db,
		500,
		leiosApplyTestEbHash(0x82),
		[]cbor.RawMessage{rawTx1, rawTx1},
	)

	appliedCommittedDuplicate := -1
	txn = db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		var err error
		appliedCommittedDuplicate, _, _, err = ls.applyEndorserBlock(
			context.Background(),
			txn,
			leiosApplyTestRankingPoint(0x87),
			4,
			503,
			leiosApplyTestEbHash(0x88),
			[]cbor.RawMessage{rawTx1},
		)
		return err
	}))
	require.Equal(t, 0, appliedCommittedDuplicate)
	requireLeiosApplyTestTxCount(t, ls, 2)
}

// On the Haskell-conformant path (Musashi prototype) the endorser block's
// transactions are applied to the ledger with their full effects, matching the
// reference ledger's applyLeiosClosure (ValidateNone), and its metadata and blob
// are stored. Previously this path stored metadata only and did not apply the
// transactions, which diverged the UTxO set from the reference.
func TestApplyEndorserBlockHaskellPathAppliesTransactions(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	rawTx, _, tx := leiosApplyTestTx(t, 0x06)

	const ebSlot = uint64(400)
	ebHash := leiosApplyTestEbHash(0x66)
	applied := -1
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		var err error
		applied, _, _, err = ls.applyEndorserBlock(
			context.Background(),
			txn,
			leiosApplyTestRankingPoint(0x77),
			1,
			ebSlot,
			ebHash,
			[]cbor.RawMessage{rawTx},
		)
		return err
	}))

	// The transaction is applied and recorded under the ranking block's point,
	// and the endorser blob is stored.
	require.Equal(t, 1, applied)
	requireLeiosApplyTestTxCount(t, ls, 1)
	gotTx := requireLeiosApplyTestApplied(t, ls, tx.Hash().Bytes())
	require.Equal(t, leiosApplyTestRankingPoint(0x77).Slot, gotTx.Slot)
	requireLeiosApplyTestEndorserBacking(
		t, db, ebSlot, ebHash, []cbor.RawMessage{rawTx},
	)
}

// leiosApplyTestTxWithOutput builds a Dijkstra endorser transaction that
// produces a single output to an enterprise (payment-only) testnet address, so
// tests can assert the produced UTxO is applied to the store.
func leiosApplyTestTxWithOutput(
	t *testing.T,
	seed byte,
) (cbor.RawMessage, lcommon.Transaction) {
	t.Helper()
	// Enterprise testnet address: header byte 0x60 + 28-byte payment key hash.
	addr := append([]byte{0x60}, bytes.Repeat([]byte{seed}, 28)...)
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{}},
		1: []any{ // outputs
			map[uint]any{
				0: addr,
				1: uint64(1_000_000),
			},
		},
		2: uint64(200_000), // fee
	})
	require.NoError(t, err)
	txCbor, err := cbor.Encode([]any{
		cbor.RawMessage(bodyCbor),
		map[uint]any{},
		nil,
		true,
	})
	require.NoError(t, err)
	tx, err := safedecode.DijkstraBlockTransaction(txCbor)
	require.NoError(t, err)
	return cbor.RawMessage(txCbor), tx
}

// The Haskell-conformant path applies endorser-block transactions with their
// full UTxO effects: an endorser transaction's produced output becomes a live
// UTxO in the store, stamped at the ranking block's slot so it rolls back with
// the ranking block. This is the fix that keeps the UTxO set — and the stake
// distribution derived from it — complete, matching the reference ledger;
// recording metadata only left the produced outputs missing, which zeroed
// delegator stake and drove the "pool has no stake in epoch snapshot" rejection.
func TestApplyEndorserBlockHaskellPathProducesUtxo(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	rawTx, tx := leiosApplyTestTxWithOutput(t, 0x6a)
	require.NotEmpty(t, tx.Produced(), "test tx must produce an output")

	rbPoint := leiosApplyTestRankingPoint(0x79)
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		applied, _, _, err := ls.applyEndorserBlock(
			context.Background(),
			txn,
			rbPoint,
			1,
			420,
			leiosApplyTestEbHash(0x6b),
			[]cbor.RawMessage{rawTx},
		)
		if err != nil {
			return err
		}
		require.Equal(t, 1, applied)
		return nil
	}))

	// The endorser transaction's produced output is a live UTxO stamped at the
	// ranking block's slot (rollback-safe) and not marked spent.
	require.True(t, outputLiveIn(t, ls, tx.Hash().Bytes(), 0))
	requireCreatedAt(
		t, ls, tx.Hash().Bytes(), 0,
		ocommon.Point{Slot: rbPoint.Slot - 1}, ocommon.Point{Slot: rbPoint.Slot},
	)
}

// The Haskell-conformant path commits the endorser-block blob in its own blob
// transaction, which the shared batch transaction's snapshot predates. Reading
// an endorser-produced output back through that batch after the shared block
// cache has evicted the blob must therefore use a fresh snapshot, which only
// applyEndorserBlock's separate-commit mark enables.
func TestApplyEndorserBlockHaskellPathResolvesProducedUtxoAfterCacheEviction(
	t *testing.T,
) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir:     t.TempDir(),
		CacheConfig: database.CborCacheConfig{BlockLRUEntries: 1},
	})
	require.NoError(t, err)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	attachTestLiveSet(t, ls)
	initializeLeiosApplyTestState(ls)
	rawTx, tx := leiosApplyTestTxWithOutput(t, 0x6c)
	require.NotEmpty(t, tx.Produced(), "test tx must produce an output")

	txn := db.Transaction(t.Context(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		_, _, _, err := ls.applyEndorserBlock(
			t.Context(),
			txn,
			leiosApplyTestRankingPoint(0x7a),
			1,
			430,
			leiosApplyTestEbHash(0x6d),
			[]cbor.RawMessage{rawTx},
		)
		if err != nil {
			return err
		}
		// A later block commit evicts the endorser block from the one-entry
		// shared cache, so the read below reaches the blob store.
		require.NoError(t, db.SetGenesisCbor(
			431,
			leiosApplyTestEbHash(0x6e),
			[]byte{0x01},
			nil,
		))
		got, err := db.CborCache().ResolveUtxoCbor(tx.Hash().Bytes(), 0, txn)
		require.NoError(t, err)
		require.Equal(t, tx.Produced()[0].Output.Cbor(), got)
		return nil
	}))
}

func TestApplyEndorserBlockHaskellPathDeduplicatesMetadata(t *testing.T) {
	t.Parallel()

	ls, db := newLeiosApplyTestLedger(t)
	rawTx, _, tx := leiosApplyTestTx(t, 0x07)
	firstPoint := leiosApplyTestRankingPoint(0x91)
	replayPoint := leiosApplyTestRankingPoint(0x93)

	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		_, _, _, err := ls.applyEndorserBlock(
			context.Background(),
			txn,
			firstPoint,
			1,
			600,
			leiosApplyTestEbHash(0x92),
			[]cbor.RawMessage{rawTx, rawTx},
		)
		return err
	}))

	txn = db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		_, _, _, err := ls.applyEndorserBlock(
			context.Background(),
			txn,
			replayPoint,
			2,
			601,
			leiosApplyTestEbHash(0x94),
			[]cbor.RawMessage{rawTx},
		)
		return err
	}))

	requireLeiosApplyTestTxCount(t, ls, 1)
	gotTx := requireLeiosApplyTestApplied(t, ls, tx.Hash().Bytes())
	require.Equal(t, firstPoint.Slot, gotTx.Slot)
	require.Equal(t, uint32(0), gotTx.BlockIndex)
	requireLeiosApplyTestEndorserBacking(
		t,
		db,
		600,
		leiosApplyTestEbHash(0x92),
		[]cbor.RawMessage{rawTx, rawTx},
	)
	requireLeiosApplyTestEndorserBacking(
		t,
		db,
		601,
		leiosApplyTestEbHash(0x94),
		[]cbor.RawMessage{rawTx},
	)
}

// leiosTestHash returns a distinct 32-byte hash whose bytes are all b, usable
// as both a map key (string form) and an endorser-block hash.
func leiosTestHash(b byte) []byte {
	return bytes.Repeat([]byte{b}, lcommon.Blake2b256Size)
}

func leiosTestRaw(t *testing.T, value any) cbor.RawMessage {
	t.Helper()
	raw, err := cbor.Encode(value)
	require.NoError(t, err)
	return cbor.RawMessage(raw)
}

func leiosTestCertifiedBlockPair(
	t *testing.T,
) (*dijkstra.DijkstraBlock, *dijkstra.DijkstraBlock, lcommon.Blake2b256) {
	t.Helper()
	return leiosTestCertifiedBlockPairAt(t, 0xE1, 100)
}

// leiosTestCertifiedBlockPairAt returns a ranking block at parentSlot that
// announces the endorser block leiosTestHash(seed), and a child 40 slots later
// that certifies it.
func leiosTestCertifiedBlockPairAt(
	t *testing.T,
	seed byte,
	parentSlot uint64,
) (*dijkstra.DijkstraBlock, *dijkstra.DijkstraBlock, lcommon.Blake2b256) {
	t.Helper()
	ebHash := lcommon.NewBlake2b256(leiosTestHash(seed))
	parent := &dijkstra.DijkstraBlock{
		BlockHeader: &dijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber: 1,
					Slot:        parentSlot,
				},
			},
			LeiosHeaderExtension: []cbor.RawMessage{
				leiosTestRaw(t, false),
				leiosTestRaw(t, []any{ebHash.Bytes(), uint64(4096)}),
			},
		},
	}
	certifier := &dijkstra.DijkstraBlock{
		BlockHeader: &dijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber: 2,
					Slot:        parentSlot + 40,
					PrevHash:    parent.Hash(),
				},
			},
			LeiosHeaderExtension: []cbor.RawMessage{
				leiosTestRaw(t, true),
				{0xf6},
			},
		},
	}
	return parent, certifier, ebHash
}

func leiosTestEnableCertifiedBlock(
	t *testing.T,
	ls *LedgerState,
	certifier *dijkstra.DijkstraBlock,
) {
	t.Helper()
	certifier.BlockBody.LeiosCertificate = &dijkstra.DijkstraLeiosCertificate{
		Signers:             []byte{0x80},
		AggregatedSignature: make([]byte, 48),
	}
	ls.config.ValidateLeiosCertificate = func(uint64, []byte, []byte, []byte) error {
		return nil
	}
	ls.consensus.Store(leiosTestCertificationSnapshot())
}

func leiosTestCertificationSnapshot() *consensusSnapshot {
	epoch := models.Epoch{
		EpochId:       5,
		StartSlot:     0,
		SlotLength:    1000,
		LengthInSlots: 200,
		EraId:         eras.DijkstraEraDesc.Id,
	}
	return &consensusSnapshot{
		currentEpoch:   epoch,
		currentEra:     eras.DijkstraEraDesc,
		currentPParams: &dijkstra.DijkstraProtocolParameters{},
		epochCache:     []models.Epoch{epoch},
	}
}

func TestEnsureReferencedEndorserBlocksRequiresCertifiedMusashiClosure(
	t *testing.T,
) {
	t.Parallel()

	parent, certifier, ebHash := leiosTestCertifiedBlockPair(t)
	available := false
	ls := &LedgerState{
		config: LedgerStateConfig{
			EndorserBlockProvider: func(
				hash []byte,
				_ uint64,
			) ([]cbor.RawMessage, bool) {
				return nil, available && bytes.Equal(hash, ebHash.Bytes())
			},
			// A zero wait disables the near-head diffusion wait. It must
			// not disable the certified-closure consistency check.
			EndorserBlockWaitSlots: 0,
		},
	}
	leiosTestEnableCertifiedBlock(t, ls, certifier)

	err := ls.ensureReferencedEndorserBlocks(
		t.Context(),
		[]gledger.Block{parent, certifier},
	)
	require.ErrorIs(t, err, errCertifiedEndorserBlockUnavailable)

	available = true
	require.NoError(t, ls.ensureReferencedEndorserBlocks(
		t.Context(),
		[]gledger.Block{parent, certifier},
	))

	ls.config.EndorserBlockProvider = nil
	err = ls.ensureReferencedEndorserBlocks(
		t.Context(),
		[]gledger.Block{parent, certifier},
	)
	require.Error(t, err)
	require.ErrorIs(t, err, errCertifiedEndorserBlockUnavailable)
	require.Contains(t, err.Error(), "no endorser block provider configured")
}

// TestEnsureReferencedEndorserBlocksRejectsProviderResultAtWrongSlot is the
// P1 regression from review, adapted for EndorserBlockProviderFunc's slot
// parameter: ensureReferencedEndorserBlocks (via endorserBlockAvailableAt)
// must pass the certified reference's own required slot to the provider, not
// some other slot, so the provider resolves exactly the (slot, hash)
// occurrence the reference needs rather than whichever one happens to be
// cached for the hash. The manifest is content-addressed, so the same hash
// can legitimately be a distinct occurrence at another slot; a provider that
// only holds that other occurrence must correctly report unavailable when
// asked about this one.
func TestEnsureReferencedEndorserBlocksRejectsProviderResultAtWrongSlot(
	t *testing.T,
) {
	t.Parallel()

	parent, certifier, ebHash := leiosTestCertifiedBlockPair(t)
	ls := &LedgerState{
		config: LedgerStateConfig{
			EndorserBlockProvider: func(
				hash []byte,
				slot uint64,
			) ([]cbor.RawMessage, bool) {
				// Only holds a different occurrence of this hash, at a slot
				// other than the one the certified reference
				// (parent.SlotNumber(), 100) actually requires.
				if !bytes.Equal(hash, ebHash.Bytes()) ||
					slot != parent.SlotNumber()+1 {
					return nil, false
				}
				return nil, true
			},
			EndorserBlockWaitSlots: 0,
		},
	}
	leiosTestEnableCertifiedBlock(t, ls, certifier)

	err := ls.ensureReferencedEndorserBlocks(
		t.Context(),
		[]gledger.Block{parent, certifier},
	)
	require.ErrorIs(t, err, errCertifiedEndorserBlockUnavailable)
}

func TestEnsureReferencedEndorserBlocksRejectsUnresolvedCertifyingParent(
	t *testing.T,
) {
	t.Parallel()

	_, certifier, _ := leiosTestCertifiedBlockPair(t)
	ls := &LedgerState{
		config: LedgerStateConfig{
			EndorserBlockProvider: func(
				[]byte,
				uint64,
			) ([]cbor.RawMessage, bool) {
				return nil, false
			},
		},
	}
	leiosTestEnableCertifiedBlock(t, ls, certifier)

	err := ls.ensureReferencedEndorserBlocks(
		t.Context(),
		[]gledger.Block{certifier},
	)
	require.Error(t, err)
	require.ErrorIs(t, err, errCertifiedEndorserBlockUnavailable)
	require.Contains(t, err.Error(), "resolve certified parent announcement")
}

// TestLeiosBackfillerSpawnDedupsByHashAndSlotIndependently is the concurrency
// regression from review: the manifest is content-addressed, so the same
// hash can legitimately be required at two different slots at once. Deduping
// in-flight fetches by hash alone let a still-in-flight fetch for one slot
// silently suppress spawn for a different slot of the same hash; awaitFetch's
// "not in flight" skip-fast then fired the moment the *first* slot's fetch
// cleared the shared key, leaving the second slot's requirement never fetched
// at all.
func TestLeiosBackfillerSpawnDedupsByHashAndSlotIndependently(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var calls []uint64
	release := make(chan struct{})

	hash := lcommon.NewBlake2b256(leiosTestHash(0xAB))
	b := &leiosBackfiller{
		fetch: func(_ context.Context, slot uint64, _ []byte) error {
			mu.Lock()
			calls = append(calls, slot)
			mu.Unlock()
			<-release
			return nil
		},
		provider: func([]byte, uint64) ([]cbor.RawMessage, bool) {
			return nil, false
		},
		logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		sem:    make(chan struct{}, leiosBackfillConcurrency),
	}
	defer close(release)

	callCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(calls)
	}

	// Slot 100's fetch starts and blocks inside fetch (simulating a live
	// in-flight network request).
	b.spawn(context.Background(), leiosEbRef{slot: 100, hash: hash})
	require.Eventually(
		t,
		func() bool { return callCount() == 1 },
		testutil.AsyncWait,
		time.Millisecond,
	)

	// Slot 200 requires the same hash while slot 100's fetch is still in
	// flight. It must be dispatched independently, not suppressed.
	b.spawn(context.Background(), leiosEbRef{slot: 200, hash: hash})
	require.Eventually(
		t,
		func() bool { return callCount() == 2 },
		testutil.AsyncWait,
		time.Millisecond,
	)

	mu.Lock()
	require.ElementsMatch(t, []uint64{100, 200}, calls)
	mu.Unlock()
}

// TestLeiosBackfillerFetchOnceDedupsWithSpawnInFlight verifies that the
// mandatory retry path observes the best-effort fetch marker for the same
// (slot, hash) reference instead of starting a redundant fetch.
func TestLeiosBackfillerFetchOnceDedupsWithSpawnInFlight(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	calls := 0
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	fetchDone := make(chan struct{})

	hash := lcommon.NewBlake2b256(leiosTestHash(0xEE))
	r := leiosEbRef{slot: 100, hash: hash}
	b := &leiosBackfiller{
		fetch: func(_ context.Context, _ uint64, _ []byte) error {
			mu.Lock()
			calls++
			mu.Unlock()
			started <- struct{}{}
			<-release
			return nil
		},
		provider: func([]byte, uint64) ([]cbor.RawMessage, bool) {
			return nil, false
		},
		logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		sem:    make(chan struct{}, leiosBackfillConcurrency),
	}

	b.spawn(t.Context(), r)
	testutil.RequireReceive(
		t,
		started,
		testutil.AsyncWait,
		"spawn fetch never started",
	)
	go func() {
		defer close(fetchDone)
		_ = b.fetchOnce(t.Context(), r, time.Millisecond)
	}()
	testutil.RequireNoReceive(
		t,
		started,
		200*time.Millisecond,
		"fetchOnce started a redundant fetch for spawn's in-flight reference",
	)

	mu.Lock()
	require.Equal(t, 1, calls)
	mu.Unlock()
	close(release)
	testutil.RequireReceive(
		t,
		fetchDone,
		testutil.AsyncWait,
		"fetchOnce did not finish",
	)
}

// TestLeiosBackfillerAwaitFetchDoesNotSkipFastOnDifferentSlotCompletion is the
// companion regression targeting awaitFetch directly: with both slots' fetches
// genuinely in flight at once, slot 100 finishing (and clearing its own
// in-flight marker) must not make awaitFetch for slot 200 -- a different
// reference to the same hash -- skip-fast and report completion before slot
// 200's own fetch has actually finished.
func TestLeiosBackfillerAwaitFetchDoesNotSkipFastOnDifferentSlotCompletion(
	t *testing.T,
) {
	t.Parallel()

	var mu sync.Mutex
	completed := map[uint64]bool{}
	releaseA := make(chan struct{})
	releaseB := make(chan struct{})
	hash := lcommon.NewBlake2b256(leiosTestHash(0xCD))

	b := &leiosBackfiller{
		fetch: func(_ context.Context, slot uint64, _ []byte) error {
			switch slot {
			case 100:
				<-releaseA
			case 200:
				<-releaseB
			}
			mu.Lock()
			completed[slot] = true
			mu.Unlock()
			return nil
		},
		provider: func(_ []byte, slot uint64) ([]cbor.RawMessage, bool) {
			mu.Lock()
			defer mu.Unlock()
			if completed[slot] {
				return nil, true
			}
			return nil, false
		},
		logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		sem:    make(chan struct{}, leiosBackfillConcurrency),
	}

	// Both slots' fetches are genuinely in flight at once.
	b.spawn(context.Background(), leiosEbRef{slot: 100, hash: hash})
	b.spawn(context.Background(), leiosEbRef{slot: 200, hash: hash})

	// Slot 100 finishes first, while slot 200 is still in flight.
	close(releaseA)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return completed[100]
	}, testutil.AsyncWait, time.Millisecond)

	done := make(chan struct{})
	go func() {
		b.awaitFetch(
			t.Context(),
			leiosEbRef{slot: 200, hash: hash},
			time.Millisecond,
			leiosBackfillMaxWait,
		)
		close(done)
	}()

	select {
	case <-done:
		t.Fatal(
			"awaitFetch for slot 200 returned before slot 200 actually completed",
		)
	case <-time.After(150 * time.Millisecond):
		// Still correctly waiting on slot 200's own fetch.
	}

	close(releaseB)
	select {
	case <-done:
	case <-time.After(testutil.AsyncWait):
		t.Fatal("awaitFetch for slot 200 did not return after it completed")
	}
}

// TestClassifyEndorserBlockFetchesKeepsDistinctSlotsOfSameHash is the
// companion regression to TestRequiredCertifiedEndorserBlocksKeepsDistinctSlots
// for classifyEndorserBlockFetches: two historical blocks announcing the
// same hash at different slots must both reach backfill, not collapse to
// one via the hash-only seen-map dedup.
func TestClassifyEndorserBlockFetchesKeepsDistinctSlotsOfSameHash(
	t *testing.T,
) {
	t.Parallel()

	sameHash := lcommon.NewBlake2b256(leiosTestHash(0xFE))
	parentX := leiosTestHash(0x11)
	parentY := leiosTestHash(0x22)
	infos := []leiosBlockInfo{
		{
			hash: "certX", prevHash: string(parentX),
			slot: 140, certifies: true,
		},
		{
			hash: "certY", prevHash: string(parentY),
			slot: 240, certifies: true,
		},
	}
	annByHash := map[string]leiosEbRef{
		string(parentX): {slot: 100, hash: sameHash},
		string(parentY): {slot: 200, hash: sameHash},
	}
	neverCached := func(leiosEbRef) bool { return false }

	// wallSlot 100_050 with waitSlots 100 puts both well into settled
	// backlog, where each certified closure is fetched.
	backfill, tipWait := classifyEndorserBlockFetches(
		infos, annByHash, 100_050, true, 100, neverCached,
	)
	require.Empty(t, tipWait)
	require.ElementsMatch(t, []leiosEbRef{
		{slot: 100, hash: sameHash, certSlot: 140, certHash: "certX"},
		{slot: 200, hash: sameHash, certSlot: 240, certHash: "certY"},
	}, backfill)
}

// TestClassifyEndorserBlockFetches verifies the classification: near the head,
// current announcements and certified parent announcements are both returned
// as tip references (splitTipWaitByApplyDependency then keeps only the
// certified closures for the ledger to wait on and fetch); in the settled
// backlog only certified parent announcements are fetched and uncertified
// historical announcements are skipped.
func TestClassifyEndorserBlockFetches(t *testing.T) {
	t.Parallel()

	var (
		hashA = leiosTestHash(0xA1) // announces ebA (historical)
		hashC = leiosTestHash(0xC1) // certifies, parent = A (historical)
		hashD = leiosTestHash(0xD1) // announces ebB (near head)
		hashE = leiosTestHash(0xE1) // announces ebE (historical, uncertified)
		ebA   = lcommon.NewBlake2b256(leiosTestHash(0x0A))
		ebB   = lcommon.NewBlake2b256(leiosTestHash(0x0B))
		ebE   = lcommon.NewBlake2b256(leiosTestHash(0x0E))
	)
	infos := []leiosBlockInfo{
		{hash: string(hashA), slot: 100, announces: true, ebHash: ebA},
		{
			hash:      string(hashC),
			prevHash:  string(hashA),
			slot:      140,
			certifies: true,
		},
		{hash: string(hashD), slot: 100_000, announces: true, ebHash: ebB},
		{hash: string(hashE), slot: 200, announces: true, ebHash: ebE},
	}
	annByHash := map[string]leiosEbRef{
		string(hashA): {slot: 100, hash: ebA},
		string(hashD): {slot: 100_000, hash: ebB},
		string(hashE): {slot: 200, hash: ebE},
	}
	neverCached := func(leiosEbRef) bool { return false }

	// wallSlot 100050, waitSlots 100: slots 100/140/200 are settled backlog,
	// slot 100000 is within the head window.
	backfill, tipWait := classifyEndorserBlockFetches(
		infos, annByHash, 100_050, true, 100, neverCached,
	)
	// Only the certified endorser block (ebA, via CertRB C's parent A) is
	// backfilled; the uncertified historical announcement (ebE) is skipped.
	require.Len(t, backfill, 1)
	require.Equal(t, ebA, backfill[0].hash)
	require.Equal(t, uint64(100), backfill[0].slot)
	// Only the near-head announcement (ebB) is a tip reference.
	require.Len(t, tipWait, 1)
	require.Equal(t, ebB, tipWait[0].hash)

	// One near-head block may certify its parent's EB and announce a new EB.
	// Both are returned as tip references, but only the parent's EB is read
	// when the certifying block is applied.
	nearParentHash := leiosTestHash(0xF1)
	nearCombinedHash := leiosTestHash(0xF2)
	nearParentEb := lcommon.NewBlake2b256(leiosTestHash(0x1F))
	nearCurrentEb := lcommon.NewBlake2b256(leiosTestHash(0x2F))
	backfill, tipWait = classifyEndorserBlockFetches(
		[]leiosBlockInfo{
			{
				hash:      string(nearParentHash),
				slot:      100_000,
				announces: true,
				ebHash:    nearParentEb,
			},
			{
				hash: string(
					nearCombinedHash,
				), prevHash: string(nearParentHash),
				slot: 100_001, announces: true, ebHash: nearCurrentEb, certifies: true,
			},
		},
		map[string]leiosEbRef{
			string(nearParentHash): {slot: 100_000, hash: nearParentEb},
		},
		100_050, true, 100, neverCached,
	)
	require.Empty(t, backfill)
	require.Len(t, tipWait, 2)
	require.ElementsMatch(
		t,
		[]lcommon.Blake2b256{nearParentEb, nearCurrentEb},
		[]lcommon.Blake2b256{tipWait[0].hash, tipWait[1].hash},
	)

	// A cached endorser block is not refetched.
	backfill, _ = classifyEndorserBlockFetches(
		infos, annByHash, 100_050, true, 100,
		func(r leiosEbRef) bool { return r.hash == ebA },
	)
	require.Empty(t, backfill)

	// With an unknown wall-clock slot every block is treated as near-head, so
	// every announcement is a tip reference and none go to backfill.
	backfill, tipWait = classifyEndorserBlockFetches(
		infos, annByHash, 0, false, 100, neverCached,
	)
	require.Empty(t, backfill)
	require.Len(t, tipWait, 3) // ebA, ebB, ebE (all announcements)
}

func TestRequiredCertifiedEndorserBlocksKeepsDistinctSlots(t *testing.T) {
	t.Parallel()

	parentA := leiosTestHash(0xA2)
	parentB := leiosTestHash(0xB2)
	sharedHash := lcommon.NewBlake2b256(leiosTestHash(0xC2))
	required, err := requiredCertifiedEndorserBlocks(
		[]leiosBlockInfo{
			{
				hash: "certA", prevHash: string(parentA),
				slot: 120, certifies: true,
			},
			{
				hash: "certB", prevHash: string(parentB),
				slot: 220, certifies: true,
			},
		},
		map[string]leiosEbRef{
			string(parentA): {slot: 100, hash: sharedHash},
			string(parentB): {slot: 200, hash: sharedHash},
		},
	)
	require.NoError(t, err)
	require.ElementsMatch(t, []leiosEbRef{
		{slot: 100, hash: sharedHash, certSlot: 120, certHash: "certA"},
		{slot: 200, hash: sharedHash, certSlot: 220, certHash: "certB"},
	}, required)
}

// leiosWaitTestSlotLen is the Shelley slot length these tests pin, so the
// slot-denominated diffusion window (EndorserBlockWaitSlots) converts to a
// wall-clock window short enough to assert on but long enough to separate
// "returned immediately" from "waited a window" without flaking.
const leiosWaitTestSlotLen = 20 * time.Millisecond

// leiosWaitTestWaitSlots matches the production default
// (CertifyByDeadlineSlots), so the window under test is
// leiosWaitTestWaitSlots * leiosWaitTestSlotLen = 400ms.
const leiosWaitTestWaitSlots = 20

const leiosWaitTestWindow = leiosWaitTestWaitSlots * leiosWaitTestSlotLen

// leiosWaitTestLongWaitSlots gives a 10s window, used by tests where the wait
// must be ended by something other than the deadline. It is far larger than
// any plausible scheduling delay on a loaded runner, so the deadline can never
// win the race against the event the test is actually exercising -- unlike a
// timer racing a short window, which is the classic flake in this file's
// shape. Nothing waits 10s: the wait ends as soon as that event fires.
const leiosWaitTestLongWaitSlots = 500

const leiosWaitTestLongWindow = leiosWaitTestLongWaitSlots * leiosWaitTestSlotLen

// withLeiosWaitTestSlotLength gives a bare-constructed LedgerState a Shelley
// slot length, which is what ensureReferencedEndorserBlocks converts the
// slot-denominated wait window with. Without it the wait is disabled outright
// and the timing assertions below would pass vacuously.
//
// It also pins the OTHER precondition every timing assertion in this file
// depends on: that the fixture's blocks are classified near-head rather than
// as settled backlog. classifyEndorserBlockFetches only calls a block
// historical when the wall-clock slot is KNOWN and more than
// EndorserBlockWaitSlots above it, and these fixtures deliberately leave
// ls.slotClock nil so CurrentSlot errors and wallKnown is false, which makes
// every block near-head no matter what slot the fixture uses. That is an
// invariant, not a coincidence: give one of these states a slot clock reading
// past the fixture slots and the near-head path stops being exercised --
// the shared-window test would skip the wait entirely (ls.leiosBackfill is
// nil) and the late-arrival test would reroute its closure to fetchRequired,
// so both would pass or fail for reasons unrelated to what they assert.
// Assert it here, once, where the fixture is established.
func withLeiosWaitTestSlotLength(t *testing.T, ls *LedgerState) {
	t.Helper()
	if _, err := ls.CurrentSlot(); err == nil {
		t.Fatal(
			"these tests require an unknown wall-clock slot so every " +
				"fixture block is classified near-head; a slot clock has " +
				"been added, so pin the fixture slots relative to it before " +
				"trusting any wait assertion in this file",
		)
	}
	ls.timeConverter = NewSlotTimeConverter(SlotTimeConverterDeps{
		ShelleyGenesis: func() *shelley.ShelleyGenesis {
			return &shelley.ShelleyGenesis{
				SlotLength: lcommon.GenesisRat{
					Rat: big.NewRat(
						int64(leiosWaitTestSlotLen/time.Millisecond),
						1000,
					),
				},
			}
		},
	})
	ls.timeConverterOnce.Do(func() {})
}

// leiosWaitTestAnnouncingBlock builds a Dijkstra ranking block that announces
// ebHash and certifies nothing.
func leiosWaitTestAnnouncingBlock(
	t *testing.T,
	blockNumber, slot uint64,
	ebHash lcommon.Blake2b256,
) *dijkstra.DijkstraBlock {
	t.Helper()
	return &dijkstra.DijkstraBlock{
		BlockHeader: &dijkstra.DijkstraBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber: blockNumber,
					Slot:        slot,
				},
			},
			LeiosHeaderExtension: []cbor.RawMessage{
				leiosTestRaw(t, false),
				leiosTestRaw(t, []any{ebHash.Bytes(), uint64(4096)}),
			},
		},
	}
}

// An announcing block does not read its own EB during application, and its
// peer may not have the body yet. It must neither block application nor trigger
// a by-point request before offer-driven prefetch can supply the content.
func TestEnsureReferencedEndorserBlocksDoesNotBlockOnUnreadAnnouncement(
	t *testing.T,
) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ebHash := lcommon.NewBlake2b256(leiosTestHash(0xA1))
		block := leiosWaitTestAnnouncingBlock(t, 1, 100, ebHash)

		var fetched, waitPolls atomic.Int64
		cfg := LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			EndorserBlockProvider: func([]byte, uint64) ([]cbor.RawMessage, bool) {
				// Counting polls that come from INSIDE waitForEndorserBlock is
				// what makes this test's verdict event-driven: a gate that
				// blocked on this announcement must poll from there, and one
				// that correctly skips it never can.
				if leiosWaitTestPolledFromWait() {
					waitPolls.Add(1)
				}
				// The endorser block never arrives.
				return nil, false
			},
			EndorserBlockFetcher: func(
				_ context.Context,
				_ uint64,
				_ []byte,
			) error {
				fetched.Add(1)
				return nil
			},
			EndorserBlockWaitSlots: leiosWaitTestWaitSlots,
		}
		ls := &LedgerState{config: cfg}
		ls.leiosBackfill = newLeiosBackfiller(cfg)
		withLeiosWaitTestSlotLength(t, ls)
		require.Equal(t, leiosWaitTestSlotLen, ls.shelleySlotLength())

		start := time.Now()
		require.NoError(t, ls.ensureReferencedEndorserBlocks(
			t.Context(),
			[]gledger.Block{block},
		))
		elapsed := time.Since(start)
		// The load-bearing assertion is event-driven, not a stopwatch: if the gate
		// blocked on this announcement it would have polled from inside
		// waitForEndorserBlock. Asserting that directly cannot flake on a loaded
		// runner, whereas a short wall-clock budget has to cover goroutine
		// scheduling as well as the absence of a window.
		require.Zero(
			t,
			waitPolls.Load(),
			"apply gate blocked on an announcement ledger application never reads",
		)
		// Clock kept only as a loose backstop against a full window being spent
		// somewhere the poll counter cannot see. Generous on purpose.
		require.Less(
			t,
			elapsed,
			leiosWaitTestWindow,
			"apply gate spent a whole diffusion window",
		)

		// Drain background work: announcing a header does not mean this peer
		// has its EB body. Notify offers drive that best-effort prefetch.
		synctest.Wait()
		require.Zero(
			t,
			fetched.Load(),
			"unoffered announcement triggered a by-point fetch",
		)
	})
}

// leiosWaitTestPolledFromWait reports whether the current call stack passes
// through waitForEndorserBlock, i.e. whether the endorser-block provider is
// being polled by the WAIT itself rather than by one of the gate's
// availability checks that run before the wait starts.
//
// A test that instead counts provider calls and flips availability on the Nth
// one is silently coupled to how many pre-wait checks the gate happens to
// make. If that count ever grows past the threshold, the endorser block
// becomes available before the wait is entered, the reference is treated as
// already cached, no wait happens at all -- and the test still passes, having
// stopped testing the thing it names. Keying on the caller instead makes the
// phase explicit and immune to that drift.
func leiosWaitTestPolledFromWait() bool {
	pcs := make([]uintptr, 64)
	n := runtime.Callers(2, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if strings.Contains(frame.Function, "waitForEndorserBlock") {
			return true
		}
		if !more {
			return false
		}
	}
}

// TestEnsureReferencedEndorserBlocksWaitsForCertifiedClosureArrivingLate pins
// the other half of the contract: a certifying ranking block's closure IS read
// at apply time and committing without it would permanently omit the endorser
// block's effects, so that wait is load-bearing and is kept. An endorser block
// that lands part-way through the window must be picked up, not skipped.
//
// The endorser block is unavailable to every check the gate makes before the
// wait, and becomes available only on the wait's own Nth poll. That makes the
// arrival late by construction -- it cannot be satisfied by a pre-wait check,
// however many of those there are -- and it is driven by the wait's progress
// rather than the wall clock, so it cannot lose a race with the deadline on a
// loaded runner. The test then asserts that the arrival really was observed
// inside the wait, which is what stops it passing vacuously if the wait is
// skipped.
func TestEnsureReferencedEndorserBlocksWaitsForCertifiedClosureArrivingLate(
	t *testing.T,
) {
	parent, certifier, ebHash := leiosTestCertifiedBlockPair(t)
	const arrivalWaitPoll = 3
	var preWaitPolls, waitPolls atomic.Int64
	var arrivedInsideWait atomic.Bool
	cfg := LedgerStateConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EndorserBlockProvider: func(
			hash []byte,
			slot uint64,
		) ([]cbor.RawMessage, bool) {
			if slot != parent.SlotNumber() {
				return nil, false
			}
			if string(hash) != string(ebHash.Bytes()) {
				return nil, false
			}
			// Once it has arrived it stays available to every caller, as a
			// real endorser block landing in the cache would -- including the
			// gate's mandatory-closure checks, which run after the wait and
			// outside its call stack.
			if arrivedInsideWait.Load() {
				return nil, true
			}
			if !leiosWaitTestPolledFromWait() {
				// Every check before the wait sees it missing, so the wait is
				// always entered and the arrival is always "late".
				preWaitPolls.Add(1)
				return nil, false
			}
			if waitPolls.Add(1) < arrivalWaitPoll {
				return nil, false
			}
			arrivedInsideWait.Store(true)
			return nil, true
		},
		EndorserBlockWaitSlots: leiosWaitTestLongWaitSlots,
	}
	ls := &LedgerState{config: cfg}
	leiosTestEnableCertifiedBlock(t, ls, certifier)
	withLeiosWaitTestSlotLength(t, ls)

	start := time.Now()
	require.NoError(t, ls.ensureReferencedEndorserBlocks(
		t.Context(),
		[]gledger.Block{parent, certifier},
	))
	require.True(
		t,
		arrivedInsideWait.Load(),
		"the closure must have been picked up by the wait; if it was never "+
			"polled from inside waitForEndorserBlock the gate did not wait "+
			"at all and this test would otherwise pass vacuously",
	)
	require.GreaterOrEqual(
		t,
		waitPolls.Load(),
		int64(arrivalWaitPoll),
		"mandatory certified closure must be waited for, not skipped",
	)
	require.Positive(
		t,
		preWaitPolls.Load(),
		"the gate is expected to check availability before waiting; if it "+
			"stops doing so this test's phase split needs revisiting",
	)
	require.Less(t, time.Since(start), leiosWaitTestLongWindow)
}

// TestEnsureReferencedEndorserBlocksSharesOneWindowAcrossMissingBlocks is the
// serial-stacking regression. The per-endorser-block waits are independent --
// none observes another's result -- so running them back to back charged the
// ledger pipeline one full diffusion window per missing endorser block. A
// batch referencing k missing endorser blocks cost k windows, which is the
// long tail of the measured apply stalls. They must share one window.
//
// Three certified closures are used because each is read at apply time, so all
// three stay blocking and only the concurrency changes.
func TestEnsureReferencedEndorserBlocksSharesOneWindowAcrossMissingBlocks(
	t *testing.T,
) {
	// Virtual time: the diffusion window elapses instantly, so the assertions
	// on its length stay exact without waiting it out.
	synctest.Test(t, func(t *testing.T) {
		const missing = 3
		cfg := LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			EndorserBlockProvider: func([]byte, uint64) ([]cbor.RawMessage, bool) {
				return nil, false
			},
			EndorserBlockWaitSlots: leiosWaitTestWaitSlots,
		}
		ls := &LedgerState{config: cfg}
		blocks := make([]gledger.Block, 0, 2*missing)
		for i := range missing {
			parent, certifier, _ := leiosTestCertifiedBlockPairAt(
				t,
				byte(0xB0+i),
				uint64(100+20*i),
			)
			leiosTestEnableCertifiedBlock(t, ls, certifier)
			blocks = append(blocks, parent, certifier)
		}
		withLeiosWaitTestSlotLength(t, ls)

		start := time.Now()
		err := ls.ensureReferencedEndorserBlocks(t.Context(), blocks)
		elapsed := time.Since(start)
		require.ErrorIs(t, err, errCertifiedEndorserBlockUnavailable)
		require.GreaterOrEqual(
			t,
			elapsed,
			leiosWaitTestWindow,
			"the window must still be honoured for references application reads",
		)
		require.Less(
			t,
			elapsed,
			2*leiosWaitTestWindow,
			"per-endorser-block waits stacked serially instead of sharing a window",
		)
	})
}

// TestSplitTipWaitByApplyDependency pins the apply-path contract itself,
// independently of timing: only the mandatory certified closures are read at
// apply time, and a block's own announcement is left to leios-notify offers.
func TestSplitTipWaitByApplyDependency(t *testing.T) {
	certified := leiosEbRef{
		slot: 100,
		hash: lcommon.NewBlake2b256(leiosTestHash(0xC1)),
	}
	announced := leiosEbRef{
		slot: 140,
		hash: lcommon.NewBlake2b256(leiosTestHash(0xC2)),
	}
	tipWait := []leiosEbRef{certified, announced}

	blocking, prefetch := splitTipWaitByApplyDependency(
		tipWait,
		[]leiosEbRef{certified},
	)
	require.Equal(t, []leiosEbRef{certified}, blocking)
	require.Equal(t, []leiosEbRef{announced}, prefetch)

	blocking, prefetch = splitTipWaitByApplyDependency(tipWait, nil)
	require.Empty(t, blocking)
	require.Equal(t, tipWait, prefetch)
}

// TestAwaitEndorserBlocksFetchesUpFront pins the second half of the wait fix:
// a reference the batch does block on has its by-point fetch dispatched up
// front, concurrently with the wait, instead of the wait polling passively and
// only falling back to a fetch once the whole diffusion window had already been
// spent. It also pins that an already-available reference costs neither a wait
// nor a fetch.
func TestAwaitEndorserBlocksFetchesUpFront(t *testing.T) {
	var cached atomic.Bool
	var fetches atomic.Int64
	cfg := LedgerStateConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EndorserBlockProvider: func([]byte, uint64) ([]cbor.RawMessage, bool) {
			return nil, cached.Load()
		},
		EndorserBlockFetcher: func(
			_ context.Context,
			_ uint64,
			_ []byte,
		) error {
			fetches.Add(1)
			// The fetch is what makes the endorser block available; nothing
			// else will deliver it during this test.
			cached.Store(true)
			return nil
		},
	}
	ls := &LedgerState{config: cfg}
	ls.leiosBackfill = newLeiosBackfiller(cfg)
	ref := leiosEbRef{
		slot: 100,
		hash: lcommon.NewBlake2b256(leiosTestHash(0xD1)),
	}

	start := time.Now()
	ls.awaitEndorserBlocks(
		t.Context(),
		[]leiosEbRef{ref},
		leiosWaitTestWindow,
		time.Millisecond,
	)
	// The fetch count is the event that matters: it proves the by-point fetch
	// was dispatched up front rather than after the window. Elapsed time is a
	// loose backstop only, so a saturated scheduler cannot fail a correct wait.
	require.Equal(
		t,
		int64(1),
		fetches.Load(),
		"wait did not dispatch the by-point fetch",
	)
	require.Less(
		t,
		time.Since(start),
		leiosWaitTestWindow,
		"wait did not dispatch the by-point fetch until the window expired",
	)

	// Already cached: no second fetch, no wait.
	start = time.Now()
	ls.awaitEndorserBlocks(
		t.Context(),
		[]leiosEbRef{ref},
		leiosWaitTestWindow,
		time.Millisecond,
	)
	require.Equal(
		t,
		int64(1),
		fetches.Load(),
		"an already-cached reference must not be fetched again",
	)
	require.Less(t, time.Since(start), leiosWaitTestWindow)
}

// leiosWaitTestHistogram returns the sample count of
// dingo_metrics_leios_eb_wait_seconds for the given outcome label.
func leiosWaitTestHistogram(
	t *testing.T,
	reg *prometheus.Registry,
	outcome string,
) uint64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "dingo_metrics_leios_eb_wait_seconds" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "outcome" &&
					label.GetValue() == outcome {
					return m.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	t.Fatalf("no eb wait histogram series for outcome %q", outcome)
	return 0
}

// TestLeiosEbWaitMetricsRecordOutcomeAndDuration covers the observability gap:
// the apply-path endorser-block wait had no metric at all, only an Info log,
// so a producer sitting in it for tens of seconds per block showed nothing in
// monitoring. Both outcomes are recorded, and both label values exist before
// any wait happens so a dashboard is not looking at an absent series.
func TestLeiosEbWaitMetricsRecordOutcomeAndDuration(t *testing.T) {
	// Virtual time: the diffusion-window expiry elapses instantly.
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewRegistry()
		var available atomic.Bool
		ls := &LedgerState{
			config: LedgerStateConfig{
				Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
				EndorserBlockProvider: func(
					[]byte,
					uint64,
				) ([]cbor.RawMessage, bool) {
					return nil, available.Load()
				},
			},
		}
		ls.metrics.init(reg)

		// Every outcome series is pre-materialized at init, before any wait.
		require.Equal(
			t,
			3,
			promtestutil.CollectAndCount(ls.metrics.leiosEbWaitSeconds),
		)
		require.Zero(t, leiosWaitTestHistogram(t, reg, "arrived"))
		require.Zero(t, leiosWaitTestHistogram(t, reg, "timeout"))
		require.Zero(t, leiosWaitTestHistogram(t, reg, "cancelled"))
		require.Zero(t, promtestutil.ToFloat64(ls.metrics.leiosEbWaitTimeouts))

		ebHash := lcommon.NewBlake2b256(leiosTestHash(0xE7))

		// Expiry: recorded as a timeout, on both the histogram and the counter.
		ls.waitForEndorserBlock(
			t.Context(),
			100,
			ebHash,
			leiosWaitTestWindow,
			time.Millisecond,
		)
		require.Equal(t, uint64(1), leiosWaitTestHistogram(t, reg, "timeout"))
		require.Equal(
			t,
			float64(1),
			promtestutil.ToFloat64(ls.metrics.leiosEbWaitTimeouts),
		)
		require.Zero(t, leiosWaitTestHistogram(t, reg, "arrived"))

		// Arrival: recorded as arrived, and does not increment the timeout
		// counter. The endorser block is made available by the provider's own
		// second call rather than by a timer racing the deadline, and the window
		// is long enough that the deadline cannot fire first regardless of load.
		available.Store(true)
		ls.waitForEndorserBlock(
			t.Context(),
			100,
			ebHash,
			leiosWaitTestLongWindow,
			time.Millisecond,
		)
		require.Equal(t, uint64(1), leiosWaitTestHistogram(t, reg, "arrived"))
		require.Equal(t, uint64(1), leiosWaitTestHistogram(t, reg, "timeout"))
		require.Equal(
			t,
			float64(1),
			promtestutil.ToFloat64(ls.metrics.leiosEbWaitTimeouts),
		)
	})
}

// TestLeiosEbWaitCancellationIsNotCountedAsTimeout covers the review finding:
// the wait's context is a timeout CHILD of the block-processing context, so its
// Done also closes when the parent is cancelled -- node shutdown, or the pass
// being aborted and restarted. That is not a diffusion-window expiry, and
// counting it as one inflates the timeout rate exactly when a node is shutting
// down or restarting its pipeline, which is when the metric is most likely to
// be read.
//
// Neither case uses a timer. Cancellation is either already in effect before
// the wait starts, or is driven by the wait's own polling, and the window is
// large enough that the deadline cannot win either race on a loaded runner.
// A timer firing at a fraction of a short window is precisely the flake this
// avoids: if it landed late the outcome would be "timeout" and the assertions
// below would fail for reasons that have nothing to do with the code.
func TestLeiosEbWaitCancellationIsNotCountedAsTimeout(t *testing.T) {
	// cancelWhen selects how the parent context is cancelled relative to the
	// wait: before it starts, or from inside the availability poll once the
	// wait is already running.
	for name, cancelOnPoll := range map[string]int64{
		"cancelled before the wait starts": 0,
		"cancelled during the wait":        3,
	} {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var polls atomic.Int64
			ls := &LedgerState{
				config: LedgerStateConfig{
					Logger: slog.New(
						slog.NewJSONHandler(io.Discard, nil),
					),
					EndorserBlockProvider: func(
						[]byte,
						uint64,
					) ([]cbor.RawMessage, bool) {
						if cancelOnPoll > 0 &&
							polls.Add(1) == cancelOnPoll {
							cancel()
						}
						// Never arrives, so only a cancellation or the
						// window can end the wait.
						return nil, false
					},
				},
			}
			ls.metrics.init(reg)

			// Every outcome series exists before any wait.
			require.Equal(
				t,
				3,
				promtestutil.CollectAndCount(ls.metrics.leiosEbWaitSeconds),
			)

			if cancelOnPoll == 0 {
				cancel()
			}

			start := time.Now()
			ls.waitForEndorserBlock(
				ctx,
				100,
				lcommon.NewBlake2b256(leiosTestHash(0xE8)),
				leiosWaitTestLongWindow,
				time.Millisecond,
			)
			require.Less(
				t,
				time.Since(start),
				leiosWaitTestLongWindow,
				"the wait must end on parent cancellation, not run out the window",
			)

			require.Equal(
				t,
				uint64(1),
				leiosWaitTestHistogram(t, reg, "cancelled"),
			)
			require.Zero(t, leiosWaitTestHistogram(t, reg, "timeout"))
			require.Zero(t, leiosWaitTestHistogram(t, reg, "arrived"))
			require.Zero(
				t,
				promtestutil.ToFloat64(ls.metrics.leiosEbWaitTimeouts),
				"a cancelled pass must not be counted as a diffusion-window timeout",
			)
		})
	}
}

// TestLeiosEbWaitCancellationLeavesCallerBehaviourUnchanged pins that the new
// classification is only a classification: a cancelled pass still runs the
// mandatory-closure check, so it still fails the chunk when a certified
// closure is missing rather than silently committing without it.
func TestLeiosEbWaitCancellationLeavesCallerBehaviourUnchanged(t *testing.T) {
	parent, certifier, _ := leiosTestCertifiedBlockPair(t)
	ls := &LedgerState{
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			EndorserBlockProvider: func(
				[]byte,
				uint64,
			) ([]cbor.RawMessage, bool) {
				return nil, false
			},
			EndorserBlockWaitSlots: leiosWaitTestWaitSlots,
		},
	}
	leiosTestEnableCertifiedBlock(t, ls, certifier)
	withLeiosWaitTestSlotLength(t, ls)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := ls.ensureReferencedEndorserBlocks(
		ctx,
		[]gledger.Block{parent, certifier},
	)
	require.ErrorIs(t, err, errCertifiedEndorserBlockUnavailable)
}

// leiosWaitTestLogBuffer is a concurrency-safe log sink. The waits under test
// dispatch a goroutine per reference and the backfiller logs from its own
// fetch goroutine, so a bare bytes.Buffer is written from several goroutines
// at once -- which the race detector correctly flags.
type leiosWaitTestLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *leiosWaitTestLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *leiosWaitTestLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestFetchRequiredReportsCancellationNotBudgetExpiry covers the second site
// with the same defect the diffusion wait had: the retry budget is a timeout
// CHILD of the block-processing context, so its Done also closes when the
// PARENT is cancelled -- node shutdown, or the pass being aborted. Reporting
// that as "the retry budget elapsed" tells an operator that peers failed to
// serve the endorser block when nothing was asked of them, and it is loudest
// exactly when a node is shutting down.
func TestFetchRequiredReportsCancellationNotBudgetExpiry(t *testing.T) {
	var logs leiosWaitTestLogBuffer
	cfg := LedgerStateConfig{
		Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{
			Level: slog.LevelDebug,
		})),
		EndorserBlockProvider: func([]byte, uint64) ([]cbor.RawMessage, bool) {
			return nil, false
		},
		EndorserBlockFetcher: func(
			_ context.Context,
			_ uint64,
			_ []byte,
		) error {
			return errors.New("no peer holds it")
		},
	}
	b := newLeiosBackfiller(cfg)
	require.NotNil(t, b)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := b.fetchRequired(
		ctx,
		leiosEbRef{
			slot: 100,
			hash: lcommon.NewBlake2b256(leiosTestHash(0xC7)),
		},
		time.Millisecond,
	)
	require.Error(t, err)
	require.NotContains(
		t,
		logs.String(),
		"certified leios endorser block fetch budget elapsed",
		"a cancelled pass must not be reported as peers failing to serve",
	)
	require.Contains(
		t,
		logs.String(),
		"certified leios endorser block fetch cancelled",
	)
}

// TestMandatoryFetchIsNotStarvedByBestEffortSpawns pins the reserved budget.
//
// spawn (best-effort) and fetchRequired (mandatory certified closure) used to
// share one semaphore. A best-effort fetch holds its slot for up to
// leiosBackfillMaxWait, so filling the semaphore with slow ones blocked a
// mandatory fetch behind them, which is reachable whenever historical
// backfill fills the semaphore. A mandatory fetch must proceed regardless.
func TestMandatoryFetchIsNotStarvedByBestEffortSpawns(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var mandatoryRan atomic.Bool
	spawned := make(chan struct{}, leiosBackfillConcurrency)

	cfg := LedgerStateConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EndorserBlockProvider: func([]byte, uint64) ([]cbor.RawMessage, bool) {
			return nil, false
		},
		EndorserBlockFetcher: func(
			_ context.Context,
			slot uint64,
			_ []byte,
		) error {
			if slot == 999 {
				// The mandatory one. Reaching here at all is the point.
				mandatoryRan.Store(true)
				return errors.New("no peer holds it")
			}
			// Best-effort: occupy the slot until the test ends.
			select {
			case spawned <- struct{}{}:
			default:
			}
			<-release
			return nil
		},
	}
	b := newLeiosBackfiller(cfg)
	require.NotNil(t, b)

	// Saturate the best-effort budget.
	for i := range leiosBackfillConcurrency {
		b.spawn(t.Context(), leiosEbRef{
			slot: uint64(100 + i),
			hash: lcommon.NewBlake2b256(leiosTestHash(byte(0xE0 + i))),
		})
	}
	for range leiosBackfillConcurrency {
		select {
		case <-spawned:
		case <-time.After(testutil.AsyncWait):
			t.Fatal("best-effort spawns never occupied the budget")
		}
	}

	// The mandatory fetch must not queue behind them.
	done := make(chan error, 1)
	go func() {
		done <- b.fetchRequired(
			t.Context(),
			leiosEbRef{
				slot: 999,
				hash: lcommon.NewBlake2b256(leiosTestHash(0xEF)),
			},
			time.Millisecond,
		)
	}()
	select {
	case <-done:
	case <-time.After(testutil.AsyncWait):
		t.Fatal(
			"mandatory certified fetch was starved by best-effort spawns; " +
				"it must have its own reserved budget",
		)
	}
	require.True(
		t,
		mandatoryRan.Load(),
		"the mandatory fetch never reached the fetcher",
	)
}

func TestUntickedClosureEventsWaitForCertifyingBlockCommit(t *testing.T) {
	t.Parallel()
	ls, db := newLeiosApplyTestLedger(t)
	closure, _ := leiosApplyTestProducerTx(t, 0xB1)
	point := leiosApplyTestRankingPoint(0xB2)
	point.Slot = 1020
	contextSlot := uint64(990)
	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus
	subID, published := bus.SubscribeWithBuffer(TransactionEventType, 8)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, subID) })
	readPublished := func() []TransactionEvent {
		t.Helper()
		// A marker sent on the same ordered lane follows every event
		// the completed transaction queued.
		marker := new(byte)
		require.True(t, bus.PublishOrdered(TransactionEventType, event.NewEvent(TransactionEventType, marker)))
		var events []TransactionEvent
		for {
			got := testutil.RequireReceive(t, published, testutil.AsyncWait, "closure transaction events")
			if got.Data == marker {
				return events
			}
			require.IsType(t, TransactionEvent{}, got.Data)
			events = append(events, got.Data.(TransactionEvent))
		}
	}
	require.NoError(t, db.Transaction(t.Context(), true).Do(func(txn *database.Txn) error {
		_, _, err := ls.applyEndorserBlockInContext(t.Context(), txn, point, 1, 990, leiosApplyTestEbHash(0xB3), []cbor.RawMessage{closure}, &contextSlot, nil)
		return err
	}))
	require.Empty(t, readPublished(), "rollover alone must not publish certifying-block transaction events")
	apply := func(txn *database.Txn) error {
		_, _, _, err := ls.applyEndorserBlock(t.Context(), txn, point, 1, 990, leiosApplyTestEbHash(0xB3), []cbor.RawMessage{closure})
		return err
	}
	require.ErrorContains(t, db.Transaction(t.Context(), true).Do(func(txn *database.Txn) error {
		if err := apply(txn); err != nil {
			return err
		}
		return errors.New("injected ranking body failure")
	}), "injected ranking body failure")
	require.Empty(t, readPublished())
	require.NoError(t, db.Transaction(t.Context(), true).Do(apply))
	events := readPublished()
	require.Len(t, events, 1, "a retry publishes the closure after the certifying block commits")
	require.True(t, pointMatches(events[0].Point, point))
	require.False(t, events[0].Rollback)
	require.NoError(t, db.Transaction(t.Context(), true).Do(apply))
	require.Empty(t, readPublished(), "replaying the certifier does not publish duplicate closure events")
}

func TestRollbackSameTipRemovesUntickedClosure(t *testing.T) {
	t.Parallel()
	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	initializeLeiosApplyTestState(ls)
	t.Cleanup(func() { require.NoError(t, ls.Close()) })
	ls.currentTip = fixture.ancestorTip
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.db.SetTip(fixture.ancestorTip, nil))
	closure, tx := leiosApplyTestProducerTx(t, 0xC1)
	contextSlot := fixture.ancestorTip.Point.Slot
	require.NoError(t, ls.db.Transaction(t.Context(), true).Do(func(txn *database.Txn) error {
		_, _, err := ls.applyEndorserBlockInContext(t.Context(), txn, fixture.currentTip.Point, fixture.currentTip.BlockNumber, contextSlot, leiosApplyTestEbHash(0xC2), []cbor.RawMessage{closure}, &contextSlot, nil)
		return err
	}))
	require.NotNil(t, ls.untickedClosure)
	require.NoError(t, ls.rollbackWithBlocks(t.Context(), fixture.ancestorTip.Point, nil, false))
	require.Nil(t, ls.untickedClosure)
	stored, err := ls.ledgerDB().GetTransactionByHash(t.Context(), tx.Hash().Bytes(), nil)
	require.NoError(t, err)
	require.Nil(t, stored, "a same-tip rollback must remove closure effects owned by the rejected next block")
}

func TestRollbackAheadOfParentRemovesUntickedClosure(t *testing.T) {
	t.Parallel()
	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	initializeLeiosApplyTestState(ls)
	t.Cleanup(func() { require.NoError(t, ls.Close()) })
	ls.currentTip = fixture.ancestorTip
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.db.SetTip(fixture.ancestorTip, nil))
	closure, tx := leiosApplyTestProducerTx(t, 0xC1)
	contextSlot := fixture.ancestorTip.Point.Slot
	require.NoError(t, ls.db.Transaction(t.Context(), true).Do(func(txn *database.Txn) error {
		_, _, err := ls.applyEndorserBlockInContext(t.Context(), txn, fixture.currentTip.Point, fixture.currentTip.BlockNumber, contextSlot, leiosApplyTestEbHash(0xC2), []cbor.RawMessage{closure}, &contextSlot, nil)
		return err
	}))
	require.NotNil(t, ls.untickedClosure)
	require.NoError(t, ls.rollbackWithBlocks(t.Context(), ocommon.Point{Slot: fixture.ancestorTip.Point.Slot + 1, Hash: fixture.ancestorTip.Point.Hash}, nil, false))
	require.Nil(t, ls.untickedClosure)
	stored, err := ls.ledgerDB().GetTransactionByHash(t.Context(), tx.Hash().Bytes(), nil)
	require.NoError(t, err)
	require.Nil(t, stored, "rollback before the certifier must remove pending closure effects")
}

func TestApplyEndorserBlockPreverifiesSignaturesAndRollsBackInvalidClosure(t *testing.T) {
	t.Parallel()
	for _, corrupt := range []bool{false, true} {
		name := "valid"
		if corrupt {
			name = "invalid"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ls, db := newLeiosApplyTestLedger(t)
			input := leiosApplyTestSeedKeyUtxo(t, db, 0x81, 5_000_000)
			firstRaw, first := leiosApplyTestSignedSpendingTx(t, 1, input, 0, 5_000_000)
			secondRaw, _ := leiosApplyTestSignedSpendingTx(t, 2, first.Hash().Bytes(), 0, 4_799_999)
			if corrupt {
				_, elems, err := decodeEndorserTxEnvelope(secondRaw)
				require.NoError(t, err)
				secondRaw, err = cbor.Encode([]any{
					elems[0], pathSignedWitnesses(pathSigner(), lcommon.Blake2b256Hash([]byte("wrong body"))), nil, true,
				})
				require.NoError(t, err)
			}
			calls := 0
			validate := func(tx lcommon.Transaction, slot uint64, state lcommon.LedgerState, pp lcommon.ProtocolParameters) error {
				lv, ok := state.(*LedgerView)
				require.True(t, ok)
				require.NotNil(t, lv.PreverifiedSignatures(), "closure validation must consume its own preverification result")
				calls++
				return lcommon.VerifyTransactionWithSignatures(tx, slot, state, pp,
					[]lcommon.UtxoValidationRuleFunc{lcommon.UtxoValidateSignatures}, lv.PreverifiedSignatures())
			}
			ls.currentEra.ValidateTxFunc = validate
			ls.activeEras[0].ValidateTxFunc = validate
			ls.publishSnapshotsLocked()
			applied, err := leiosApplyTestApplyEndorserBlock(t, ls, db,
				leiosApplyTestRankingPoint(0x41), 1, 1_000, leiosApplyTestEbHash(0x42), firstRaw, secondRaw)
			require.Equal(t, 2, calls)
			if corrupt {
				require.Error(t, err)
				requireLeiosApplyTestTxCount(t, ls, 0)
				require.True(
					t, outputLiveIn(t, ls, input, 0),
					"the rolled back closure spent its input",
				)
			} else {
				require.NoError(t, err)
				require.Equal(t, 2, applied)
				requireLeiosApplyTestTxCount(t, ls, 2)
			}
		})
	}
}

// leiosApplyTestReferencingTx builds a Dijkstra endorser transaction that
// only references refTxId#0, producing a single output.
func leiosApplyTestReferencingTx(
	t *testing.T,
	seed byte,
	refTxId []byte,
) (cbor.RawMessage, lcommon.Transaction) {
	t.Helper()
	addr := append([]byte{0x60}, bytes.Repeat([]byte{seed}, 28)...)
	bodyCbor, err := cbor.Encode(map[uint]any{
		0:  cbor.Tag{Number: 258, Content: []any{}},
		1:  []any{map[uint]any{0: addr, 1: uint64(500_000)}},
		2:  uint64(200_000) + uint64(seed),
		18: cbor.Tag{Number: 258, Content: []any{[]any{refTxId, uint64(0)}}},
	})
	require.NoError(t, err)
	return leiosApplyTestTxFromBody(t, bodyCbor)
}

// A closure [B, A, B] where B references output R and A spends R takes
// capacity for every entry, including the final B that is not applied again.
// The final B is measured after A spent R, so its reference script must
// resolve from the closure's own state: counting it as zero would admit a
// closure one reference script over the bound.
func TestApplyEndorserBlockClosureCountsSkippedTxReferenceScript(t *testing.T) {
	t.Parallel()

	const scriptSize = 1000
	script := bytes.Repeat([]byte{0x51}, scriptSize)
	scriptRef, err := cbor.Encode([]any{uint(3), script})
	require.NoError(t, err)

	cases := []struct {
		name         string
		refScriptCap uint32
		accepted     bool
	}{
		// B, A and the repeated B each count the script once.
		{"cap holds three measurements", 3 * scriptSize, true},
		{"cap one short of three measurements", 3*scriptSize - 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ls, db := newLeiosApplyTestLedger(t)
			pparams, ok := ls.currentPParams.(*dijkstra.DijkstraProtocolParameters)
			require.True(t, ok)
			pparams.MaxRefScriptSizePerEndorserBlock = tc.refScriptCap
			ls.publishSnapshotsLocked()

			refTxId := bytes.Repeat([]byte{0xd1}, lcommon.Blake2b256Size)
			addr := append([]byte{0x60}, bytes.Repeat([]byte{0xd2}, 28)...)
			output, err := cbor.Encode(map[uint]any{
				0: addr,
				1: uint64(2_000_000),
				3: cbor.Tag{Number: 24, Content: scriptRef},
			})
			require.NoError(t, err)
			fxSeedOutput(t, db, refTxId, 0, 1, output)

			rawB, _ := leiosApplyTestReferencingTx(t, 0xd3, refTxId)
			rawA, txA := leiosApplyTestSpendingTx(t, 0xd4, refTxId, 0)

			_, err = leiosApplyTestApplyEndorserBlock(
				t, ls, db, leiosApplyTestRankingPoint(0x31), 1, 920,
				leiosApplyTestEbHash(0xd5), rawB, rawA, rawB,
			)
			if tc.accepted {
				require.NoError(t, err)
				require.False(t, outputLiveIn(t, ls, refTxId, 0))
				requireLeiosApplyTestApplied(t, ls, txA.Hash().Bytes())
				return
			}
			require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
			require.ErrorContains(t, err, "exceeds protocol capacity")
		})
	}
}

// A transaction an earlier endorser block already applied is skipped in a
// later closure but still takes capacity. Its reference script may sit in an
// output that block also spent, so it resolves from stored state, spent
// outputs included.
func TestApplyEndorserBlockClosureCountsHeldTxWithSpentReferenceScript(
	t *testing.T,
) {
	t.Parallel()

	const scriptSize = 1000
	scriptRef, err := cbor.Encode([]any{
		uint(3), bytes.Repeat([]byte{0x51}, scriptSize),
	})
	require.NoError(t, err)

	cases := []struct {
		name         string
		refScriptCap uint32
		accepted     bool
	}{
		{"cap holds one measurement", scriptSize, true},
		{"cap one short of one measurement", scriptSize - 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ls, db := newLeiosApplyTestLedger(t)
			addr := append([]byte{0x60}, bytes.Repeat([]byte{0xe2}, 28)...)
			// The producer's body is what resolves R once it is spent.
			producerBody, err := cbor.Encode(map[uint]any{
				0: cbor.Tag{Number: 258, Content: []any{}},
				1: []any{map[uint]any{
					0: addr,
					1: uint64(2_000_000),
					3: cbor.Tag{Number: 24, Content: scriptRef},
				}},
				2: uint64(200_000),
			})
			require.NoError(t, err)
			rawP, txP := leiosApplyTestTxFromBody(t, producerBody)
			refTxId := txP.Hash().Bytes()
			rawB, _ := leiosApplyTestReferencingTx(t, 0xe3, refTxId)
			rawA, _ := leiosApplyTestSpendingTx(t, 0xe4, refTxId, 0)
			_, err = leiosApplyTestApplyEndorserBlock(
				t, ls, db, leiosApplyTestRankingPoint(0x40), 1, 929,
				leiosApplyTestEbHash(0xe7), rawP,
			)
			require.NoError(t, err)

			// The first block applies B and A, so R is spent when the second
			// block holds B again. Its bound is the one under test.
			_, err = leiosApplyTestApplyEndorserBlock(
				t, ls, db, leiosApplyTestRankingPoint(0x41), 2, 930,
				leiosApplyTestEbHash(0xe5), rawB, rawA,
			)
			require.NoError(t, err)
			require.False(t, outputLiveIn(t, ls, refTxId, 0))

			pparams, ok := ls.currentPParams.(*dijkstra.DijkstraProtocolParameters)
			require.True(t, ok)
			pparams.MaxRefScriptSizePerEndorserBlock = tc.refScriptCap
			ls.publishSnapshotsLocked()

			_, err = leiosApplyTestApplyEndorserBlock(
				t, ls, db, leiosApplyTestRankingPoint(0x42), 3, 931,
				leiosApplyTestEbHash(0xe6), rawB,
			)
			if tc.accepted {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
			require.ErrorContains(t, err, "exceeds protocol capacity")
		})
	}
}

// A transaction that fails phase-2 validation consumes only its collateral,
// yet the reference-script measure reads its regular inputs. When a later
// closure transaction spends that regular input, the repeated invalid
// transaction is skipped but must still resolve it from stored state, as its
// first application did.
func TestApplyEndorserBlockClosureCountsSkippedInvalidTxRegularInput(
	t *testing.T,
) {
	t.Parallel()

	const scriptSize = 1000
	scriptRef, err := cbor.Encode([]any{
		uint(3), bytes.Repeat([]byte{0x51}, scriptSize),
	})
	require.NoError(t, err)

	cases := []struct {
		name         string
		refScriptCap uint32
		accepted     bool
	}{
		// I, A and the repeated I each count the script once.
		{"cap holds three measurements", 3 * scriptSize, true},
		{"cap one short of three measurements", 3*scriptSize - 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ls, db := newLeiosApplyTestLedger(t)
			pparams, ok := ls.currentPParams.(*dijkstra.DijkstraProtocolParameters)
			require.True(t, ok)
			pparams.MaxRefScriptSizePerEndorserBlock = tc.refScriptCap
			ls.publishSnapshotsLocked()

			scriptTxId := bytes.Repeat([]byte{0xf1}, lcommon.Blake2b256Size)
			collateralTxId := bytes.Repeat([]byte{0xf2}, lcommon.Blake2b256Size)
			addr := append([]byte{0x60}, bytes.Repeat([]byte{0xf3}, 28)...)
			scriptOutput, err := cbor.Encode(map[uint]any{
				0: addr,
				1: uint64(2_000_000),
				3: cbor.Tag{Number: 24, Content: scriptRef},
			})
			require.NoError(t, err)
			fxSeedOutput(t, db, scriptTxId, 0, 1, scriptOutput)
			collateralOutput, err := cbor.Encode(map[uint]any{
				0: addr,
				1: uint64(5_000_000),
			})
			require.NoError(t, err)
			fxSeedOutput(t, db, collateralTxId, 0, 1, collateralOutput)

			invalidBody, err := cbor.Encode(map[uint]any{
				0:  cbor.Tag{Number: 258, Content: []any{[]any{scriptTxId, uint64(0)}}},
				1:  []any{map[uint]any{0: addr, 1: uint64(500_000)}},
				2:  uint64(200_000),
				13: cbor.Tag{Number: 258, Content: []any{[]any{collateralTxId, uint64(0)}}},
			})
			require.NoError(t, err)
			rawI, err := cbor.Encode([]any{
				cbor.RawMessage(invalidBody), map[uint]any{}, nil, false,
			})
			require.NoError(t, err)
			rawA, _ := leiosApplyTestSpendingTx(t, 0xf4, scriptTxId, 0)

			_, err = leiosApplyTestApplyEndorserBlock(
				t, ls, db, leiosApplyTestRankingPoint(0x33), 1, 940,
				leiosApplyTestEbHash(0xf5),
				cbor.RawMessage(rawI), rawA, cbor.RawMessage(rawI),
			)
			if tc.accepted {
				require.NoError(t, err)
				require.False(t, outputLiveIn(t, ls, scriptTxId, 0))
				return
			}
			require.ErrorIs(t, err, ErrInvalidLeiosEndorserBlockTransactions)
			require.ErrorContains(t, err, "exceeds protocol capacity")
		})
	}
}
