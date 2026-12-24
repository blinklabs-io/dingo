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
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/leiosdb"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// leiosDenseOutputsPerTx is the number of produced outputs in each dense
// endorser transaction. Each output stages one UTxO offset and each
// transaction one transaction offset.
const leiosDenseOutputsPerTx = 8

// leiosDenseOffsetEntryBytes is the key-plus-value size charged per staged
// offset entry when sizing the dense endorser block from the store budget.
const leiosDenseOffsetEntryBytes = 96

// leiosApplyDenseTx builds the idx-th Dijkstra endorser transaction of a
// dense endorser block: no inputs, leiosDenseOutputsPerTx distinct outputs and
// a distinct fee, so every transaction hash and produced reference is unique.
func leiosApplyDenseTx(
	t *testing.T,
	idx int,
) (cbor.RawMessage, lcommon.Transaction) {
	t.Helper()
	outputs := make([]any, 0, leiosDenseOutputsPerTx)
	for j := range leiosDenseOutputsPerTx {
		addr := make([]byte, 29)
		addr[0] = 0x60
		binary.BigEndian.PutUint32(addr[1:], uint32(idx)) //nolint:gosec
		binary.BigEndian.PutUint32(addr[5:], uint32(j)+1) //nolint:gosec
		outputs = append(outputs, map[uint]any{
			0: addr,
			1: uint64(1_000_000),
		})
	}
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{}},
		1: outputs,
		2: 200_000 + uint64(idx), //nolint:gosec
	})
	require.NoError(t, err)
	return leiosApplyTestTxFromBody(t, bodyCbor)
}

// newLeiosApplyDenseLedger opens a ledger over a Badger store whose memtable
// is small enough that one dense endorser block exceeds a single write
// transaction. It returns the number of transactions that is about three
// times what one blob transaction accepts.
func newLeiosApplyDenseLedger(
	t *testing.T,
) (*LedgerState, *database.Database, int) {
	t.Helper()
	db, err := dbtest.NewDatabaseWithOptions(t, dbtest.Options{
		Config: &database.Config{DataDir: t.TempDir()},
		Blob: dbtest.StorageProvider{
			Config: map[string]any{
				"memTableSize":   uint64(1 << 18),
				"valueThreshold": uint64(1024),
			},
		},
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

	budget, ok := db.Blob().(blob.TxnBudget)
	require.True(t, ok, "badger must report its transaction budget")
	probe := db.BlobTxn(true)
	remaining, ok := budget.RemainingTxnEntries(
		probe.Blob(),
		leiosDenseOffsetEntryBytes,
	)
	require.NoError(t, probe.Rollback())
	require.True(t, ok)
	require.Positive(t, remaining)
	entriesPerTx := leiosDenseOutputsPerTx + 1
	return ls, db, (3*remaining)/entriesPerTx + 1
}

func leiosApplyDenseBlock(
	t *testing.T,
	count int,
) ([]cbor.RawMessage, []lcommon.Transaction) {
	t.Helper()
	raws := make([]cbor.RawMessage, count)
	txs := make([]lcommon.Transaction, count)
	for i := range count {
		raws[i], txs[i] = leiosApplyDenseTx(t, i)
	}
	return raws, txs
}

// An endorser block whose offset writes exceed one Badger write transaction
// still applies inside the shared transaction, and every produced output
// resolves both inside that transaction and after it commits.
func TestApplyEndorserBlockDenseOffsetsExceedBlobTransaction(t *testing.T) {
	t.Parallel()

	ls, db, count := newLeiosApplyDenseLedger(t)
	raws, txs := leiosApplyDenseBlock(t, count)
	rbPoint := leiosApplyTestRankingPoint(0x51)

	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		applied, _, _, err := ls.applyEndorserBlock(
			context.Background(),
			txn,
			rbPoint,
			1,
			700,
			leiosApplyTestEbHash(0x52),
			raws,
		)
		if err != nil {
			return err
		}
		require.Equal(t, count, applied)
		last := txs[count-1]
		got, err := db.CborCache().ResolveUtxoCbor(
			last.Hash().Bytes(),
			uint32(leiosDenseOutputsPerTx-1),
			txn,
		)
		require.NoError(t, err)
		require.Equal(t, last.Produced()[leiosDenseOutputsPerTx-1].Output.Cbor(), got)
		return nil
	}))

	read := db.Transaction(context.Background(), false)
	defer read.Release()
	for _, tx := range txs {
		for idx, utxo := range tx.Produced() {
			got, err := db.CborCache().ResolveUtxoCbor(
				tx.Hash().Bytes(),
				uint32(idx), //nolint:gosec
				read,
			)
			require.NoError(t, err)
			require.Equal(t, utxo.Output.Cbor(), got)
		}
	}
}

func requireLeiosDenseOutputsResolve(
	t *testing.T,
	db *database.Database,
	txs []lcommon.Transaction,
) {
	t.Helper()
	read := db.Transaction(context.Background(), false)
	defer read.Release()
	for _, tx := range txs {
		for idx, utxo := range tx.Produced() {
			got, err := db.CborCache().ResolveUtxoCbor(
				tx.Hash().Bytes(),
				uint32(idx), //nolint:gosec
				read,
			)
			require.NoError(t, err)
			require.Equal(t, utxo.Output.Cbor(), got)
		}
	}
}

func applyLeiosDenseBlock(
	ls *LedgerState,
	db *database.Database,
	rbPoint ocommon.Point,
	ebSlot uint64,
	ebHash []byte,
	raws []cbor.RawMessage,
) error {
	txn := db.Transaction(context.Background(), true)
	return txn.Do(func(txn *database.Txn) error {
		_, _, _, err := ls.applyEndorserBlock(
			context.Background(),
			txn,
			rbPoint,
			1,
			ebSlot,
			ebHash,
			raws,
		)
		return err
	})
}

// A later endorser block in the same shared transaction can spend an output
// of an earlier dense one. The earlier block's offsets were committed outside
// the shared transaction, so the spend resolves the produced output through a
// fresh snapshot, and the shared transaction still commits.
func TestApplyEndorserBlockDenseOffsetsReadableByLaterBlock(t *testing.T) {
	t.Parallel()

	ls, db, count := newLeiosApplyDenseLedger(t)
	raws, txs := leiosApplyDenseBlock(t, count)
	rbPoint := leiosApplyTestRankingPoint(0x53)
	spent := txs[count/2]
	spendRaw, _ := leiosApplyTestSpendingTx(t, 0x54, spent.Hash().Bytes(), 3)

	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		if _, _, _, err := ls.applyEndorserBlock(
			context.Background(), txn, rbPoint, 1, 710,
			leiosApplyTestEbHash(0x55), raws,
		); err != nil {
			return err
		}
		_, _, _, err := ls.applyEndorserBlock(
			context.Background(), txn, rbPoint, 1, 711,
			leiosApplyTestEbHash(0x56), []cbor.RawMessage{spendRaw},
		)
		return err
	}))
	require.False(
		t, outputLiveIn(t, ls, spent.Hash().Bytes(), 3),
		"the later block must spend the dense output",
	)
	requireLeiosDenseOutputsResolve(t, db, txs)
}

// A transaction later in the same dense endorser block can spend an output
// of an earlier one. Its offsets are written only after every transaction of
// the block is applied, so the spend must not read them, and the shared
// transaction still commits.
func TestApplyEndorserBlockDenseOffsetsSpentWithinBlock(t *testing.T) {
	t.Parallel()

	ls, db, count := newLeiosApplyDenseLedger(t)
	raws, txs := leiosApplyDenseBlock(t, count)
	spent := txs[0]
	spendRaw, spendTx := leiosApplyTestSpendingTx(
		t, 0x5b, spent.Hash().Bytes(), 3,
	)
	raws = append(raws, spendRaw)

	require.NoError(t, applyLeiosDenseBlock(
		ls, db, leiosApplyTestRankingPoint(0x5c), 715,
		leiosApplyTestEbHash(0x5d), raws,
	))
	requireLeiosApplyTestTxCount(t, ls, count+1)
	require.False(t, outputLiveIn(t, ls, spent.Hash().Bytes(), 3))
	require.True(
		t, outputLiveIn(t, ls, spendTx.Hash().Bytes(), 0),
		"the spend's own output is live",
	)
	requireLeiosDenseOutputsResolve(t, db, append(txs, spendTx))
}

// leiosOffsetCommitFault delegates batching to Badger's real transaction
// budget and fails the second transaction that stages offsets at Commit.
type leiosOffsetCommitFault struct {
	blob.BlobStore
	budget         blob.TxnBudget
	err            error
	beforeFirst    func()
	commitAttempts int
	committed      int
}

func installLeiosOffsetCommitFault(
	t *testing.T,
	db *database.Database,
	beforeFirst func(),
) *leiosOffsetCommitFault {
	t.Helper()
	base := db.Blob()
	budget, ok := base.(blob.TxnBudget)
	require.True(t, ok, "badger must report its transaction budget")
	store := &leiosOffsetCommitFault{
		BlobStore:   base,
		budget:      budget,
		err:         errors.New("injected crash between offset batches"),
		beforeFirst: beforeFirst,
	}
	db.SetBlobStore(store)
	return store
}

func (s *leiosOffsetCommitFault) NewTransaction(write bool) types.Txn {
	txn := s.BlobStore.NewTransaction(write)
	if !write {
		return txn
	}
	return &leiosOffsetFaultTxn{Txn: txn, store: s}
}

func (s *leiosOffsetCommitFault) RemainingTxnEntries(
	txn types.Txn,
	entryBytes int,
) (int, bool) {
	return s.budget.RemainingTxnEntries(unwrapLeiosOffsetFaultTxn(txn), entryBytes)
}

func (s *leiosOffsetCommitFault) Get(
	txn types.Txn,
	key []byte,
) ([]byte, error) {
	return s.BlobStore.Get(unwrapLeiosOffsetFaultTxn(txn), key)
}

func (s *leiosOffsetCommitFault) Set(txn types.Txn, key, value []byte) error {
	return s.BlobStore.Set(unwrapLeiosOffsetFaultTxn(txn), key, value)
}

func (s *leiosOffsetCommitFault) SetTx(txn types.Txn, hash, data []byte) error {
	wrapped := txn.(*leiosOffsetFaultTxn)
	if err := s.BlobStore.SetTx(wrapped.Txn, hash, data); err != nil {
		return err
	}
	wrapped.stagedOffsets = true
	return nil
}

func (s *leiosOffsetCommitFault) SetUtxo(
	txn types.Txn,
	txID []byte,
	index uint32,
	data []byte,
) error {
	wrapped := txn.(*leiosOffsetFaultTxn)
	if err := s.BlobStore.SetUtxo(wrapped.Txn, txID, index, data); err != nil {
		return err
	}
	wrapped.stagedOffsets = true
	return nil
}

type leiosOffsetFaultTxn struct {
	types.Txn
	store         *leiosOffsetCommitFault
	stagedOffsets bool
}

func (t *leiosOffsetFaultTxn) Commit() error {
	if !t.stagedOffsets {
		return t.Txn.Commit()
	}
	t.store.commitAttempts++
	if t.store.committed != 0 {
		return t.store.err
	}
	if t.store.beforeFirst != nil {
		t.store.beforeFirst()
	}
	if err := t.Txn.Commit(); err != nil {
		return err
	}
	t.store.committed++
	return nil
}

func unwrapLeiosOffsetFaultTxn(txn types.Txn) types.Txn {
	if wrapped, ok := txn.(*leiosOffsetFaultTxn); ok {
		return wrapped.Txn
	}
	return txn
}

func requireLeiosDenseOffsetProgress(
	t *testing.T,
	store *leiosOffsetCommitFault,
	txs []lcommon.Transaction,
	ref leiosdb.Ref,
) {
	t.Helper()
	require.Equal(t, 2, store.commitAttempts)
	require.Equal(t, 1, store.committed, "the first offset batch must commit")
	read := store.NewTransaction(false)
	defer func() { require.NoError(t, read.Rollback()) }()
	firstHash := txs[0].Hash().Bytes()
	data, err := store.GetTx(read, firstHash)
	require.NoError(t, err)
	txOffset, err := database.DecodeTxOffset(data)
	require.NoError(t, err)
	require.Equal(t, ref.Slot, txOffset.BlockSlot)
	require.Equal(t, ref.Hash, txOffset.BlockHash[:])
	data, err = store.GetUtxo(read, firstHash, 0)
	require.NoError(t, err)
	utxoOffset, err := database.DecodeUtxoOffset(data)
	require.NoError(t, err)
	require.Equal(t, ref.Slot, utxoOffset.BlockSlot)
	require.Equal(t, ref.Hash, utxoOffset.BlockHash[:])
	lastHash := txs[len(txs)-1].Hash().Bytes()
	_, err = store.GetTx(read, lastHash)
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound)
	_, err = store.GetUtxo(read, lastHash, 0)
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound)
}

// A failure between offset batches leaves the committed batches unreferenced:
// the aborted transaction recorded no transaction, and a fresh apply of the
// same endorser block records every transaction and resolves every output.
func TestApplyEndorserBlockDenseOffsetsCrashBetweenBatches(t *testing.T) {
	t.Parallel()

	ls, db, count := newLeiosApplyDenseLedger(t)
	raws, txs := leiosApplyDenseBlock(t, count)
	rbPoint := leiosApplyTestRankingPoint(0x57)
	ref := leiosdb.Ref{Slot: 720, Hash: leiosApplyTestEbHash(0x58)}

	fault := installLeiosOffsetCommitFault(t, db, nil)
	err := applyLeiosDenseBlock(ls, db, rbPoint, ref.Slot, ref.Hash, raws)
	require.ErrorIs(t, err, fault.err)
	requireLeiosDenseOffsetProgress(t, fault, txs, ref)
	requireLeiosApplyTestTxCount(t, ls, 0)

	db.SetBlobStore(fault.BlobStore)
	require.NoError(t, applyLeiosDenseBlock(
		ls, db, rbPoint, ref.Slot, ref.Hash, raws,
	))
	requireLeiosApplyTestTxCount(t, ls, count)
	requireLeiosDenseOutputsResolve(t, db, txs)
}

// The closure commits in the LeiosDB before any offset batch that points into
// it, so a crash after the first committed batch never leaves an offset naming
// a closure the store lacks, and the retry rewrites the same record.
func TestApplyEndorserBlockClosureCommitsBeforeOffsets(t *testing.T) {
	t.Parallel()

	ls, db, count := newLeiosApplyDenseLedger(t)
	raws, txs := leiosApplyDenseBlock(t, count)
	rbPoint := leiosApplyTestRankingPoint(0x5e)
	ebHash := leiosApplyTestEbHash(0x5f)
	store, err := db.LeiosDB()
	require.NoError(t, err)
	ref := leiosdb.Ref{Slot: 740, Hash: ebHash}

	var closureBeforeOffsets []byte
	var closureErr error
	fault := installLeiosOffsetCommitFault(t, db, func() {
		closureBeforeOffsets, closureErr = store.GetClosure(ref)
	})
	err = applyLeiosDenseBlock(ls, db, rbPoint, ref.Slot, ref.Hash, raws)
	require.ErrorIs(t, err, fault.err)
	requireLeiosDenseOffsetProgress(t, fault, txs, ref)
	require.NoError(t, closureErr, "closure must commit before offsets")
	require.NotEmpty(t, closureBeforeOffsets)

	db.SetBlobStore(fault.BlobStore)
	require.NoError(t, applyLeiosDenseBlock(
		ls, db, rbPoint, ref.Slot, ref.Hash, raws,
	))
	closure, err := store.GetClosure(ref)
	require.NoError(t, err)
	require.Equal(t, closureBeforeOffsets, closure)
	requireLeiosDenseOutputsResolve(t, db, txs)
}

// Rolling back the ranking block that admitted a dense endorser block removes
// its transactions, and applying the block again afterwards is correct even
// though the rollback cannot stage every offset delete in one transaction.
func TestApplyEndorserBlockDenseOffsetsRollbackThenReapply(t *testing.T) {
	t.Parallel()

	ls, db, count := newLeiosApplyDenseLedger(t)
	raws, txs := leiosApplyDenseBlock(t, count)
	rbPoint := leiosApplyTestRankingPoint(0x59)
	ebHash := leiosApplyTestEbHash(0x5a)

	require.NoError(t, applyLeiosDenseBlock(ls, db, rbPoint, 730, ebHash, raws))
	requireTxIndexCount(t, ls, count)

	rollback := db.Transaction(context.Background(), true)
	require.NoError(t, rollback.Do(func(txn *database.Txn) error {
		if _, _, err := db.TruncateAfterSlot(
			context.Background(), ocommon.Point{}, 0, txn,
		); err != nil {
			return err
		}
		ls.stageUtxoSetRollback(
			dbadapter.Txn(txn), ocommon.Point{},
		)
		return nil
	}))
	requireTxIndexCount(t, ls, 0)

	require.NoError(t, applyLeiosDenseBlock(ls, db, rbPoint, 730, ebHash, raws))
	requireTxIndexCount(t, ls, count)
	requireLeiosDenseOutputsResolve(t, db, txs)
}

// requireTxIndexCount asserts how many transactions the LedgerDB indexes.
func requireTxIndexCount(t *testing.T, ls *LedgerState, want int) {
	t.Helper()
	r, ok := ls.config.UtxoSet.(TxIndexReader)
	require.True(t, ok, "the LedgerDB keeps no transaction index")
	got := 0
	require.NoError(t, r.EachTxIndexEntry(func(TxIndexEntry) error {
		got++
		return nil
	}))
	require.Equal(t, want, got)
}
