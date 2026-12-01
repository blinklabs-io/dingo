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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	metadataSqlite "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	dbtestutil "github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// TestConsumedInputKeyEquality verifies that consumedInputKey compares two
// inputs by hash and index the same way the fmt.Sprintf("%x:%d", ...) string
// key it replaced did: equal for a repeated (hash, index) pair, distinct
// when either component differs. ensureTransactionConsumedUtxos relies on
// this equality to dedup a transaction's Consumed() set, which can
// legitimately list the same input more than once.
func TestConsumedInputKeyEquality(t *testing.T) {
	t.Parallel()

	hashA := strings.Repeat("ab", 32)
	hashB := strings.Repeat("cd", 32)

	inputA0 := shelley.MustNewShelleyTransactionInput(hashA, 0)
	inputA0Again := shelley.MustNewShelleyTransactionInput(hashA, 0)
	inputA1 := shelley.MustNewShelleyTransactionInput(hashA, 1)
	inputB0 := shelley.MustNewShelleyTransactionInput(hashB, 0)

	require.Equal(
		t,
		newConsumedInputKey(inputA0),
		newConsumedInputKey(inputA0Again),
		"same hash and index must produce equal keys",
	)
	require.NotEqual(
		t,
		newConsumedInputKey(inputA0),
		newConsumedInputKey(inputA1),
		"same hash but different index must produce distinct keys",
	)
	require.NotEqual(
		t,
		newConsumedInputKey(inputA0),
		newConsumedInputKey(inputB0),
		"same index but different hash must produce distinct keys",
	)
}

// TestConsumedInputKeyAllocationFree pins the perf property this type
// exists for. The dedup key it replaced was built with
// fmt.Sprintf("%x:%d", inputTxId, input.Index()), which profiling on a live
// Preview-sync node showed allocating on essentially every consumed input
// across every applied transaction (encoding/hex.EncodeToString and
// fmt.Sprintf together accounted for a double-digit percentage of the
// process's cumulative heap allocations). Building the key from
// input.Id()/input.Index() as plain value types must not allocate at all.
func TestConsumedInputKeyAllocationFree(t *testing.T) {
	// Match the type consumed inputs actually have on the hot path:
	// tx.Consumed() returns []lcommon.TransactionInput, so the loop variable
	// is already interface-typed and boxing has already happened once
	// upstream, not on every newConsumedInputKey call.
	var input lcommon.TransactionInput = shelley.MustNewShelleyTransactionInput(
		strings.Repeat("11", 32),
		7,
	)

	allocs := testing.AllocsPerRun(1000, func() {
		_ = newConsumedInputKey(input)
	})

	require.Equal(
		t,
		float64(0),
		allocs,
		"constructing the consumed-input dedup key must not allocate",
	)
}

// BenchmarkConsumedInputKeyOldPattern reproduces, verbatim, the dedup-key
// construction ensureTransactionConsumedUtxos used before this change: a hex-formatted "hash:index" string built with
// fmt.Sprintf, once per consumed input, purely to key a same-transaction
// "seen" dedup set. Kept for direct before/after comparison against
// BenchmarkConsumedInputKeyNewPattern.
func BenchmarkConsumedInputKeyOldPattern(b *testing.B) {
	var input lcommon.TransactionInput = shelley.MustNewShelleyTransactionInput(
		strings.Repeat("ab", 32),
		3,
	)
	inputTxId := ledgerInputIDBytes(input)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = fmt.Sprintf("%x:%d", inputTxId, input.Index())
	}
}

// BenchmarkConsumedInputKeyNewPattern measures the replacement: a
// comparable consumedInputKey struct built directly from input.Id() and
// input.Index(), with no formatting and no heap allocation. input is
// interface-typed here to match tx.Consumed()'s []lcommon.TransactionInput,
// the type consumed inputs actually have on the hot path.
func BenchmarkConsumedInputKeyNewPattern(b *testing.B) {
	var input lcommon.TransactionInput = shelley.MustNewShelleyTransactionInput(
		strings.Repeat("ab", 32),
		3,
	)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = newConsumedInputKey(input)
	}
}

func testPoolRegistrationCertificate(
	seed byte,
) *lcommon.PoolRegistrationCertificate {
	return &lcommon.PoolRegistrationCertificate{
		CertType: uint(lcommon.CertificateTypePoolRegistration),
		Operator: lcommon.PoolKeyHash(
			lcommon.NewBlake2b224([]byte{seed, 0x01}),
		),
		VrfKeyHash: lcommon.VrfKeyHash(
			lcommon.NewBlake2b256([]byte{seed, 0x02}),
		),
		Pledge: 1_000_000,
		Cost:   340_000_000,
		Margin: cbor.Rat{Rat: big.NewRat(1, 20)},
		RewardAccount: lcommon.AddrKeyHash(
			lcommon.NewBlake2b224([]byte{seed, 0x03}),
		),
		PoolOwners: []lcommon.AddrKeyHash{
			lcommon.AddrKeyHash(lcommon.NewBlake2b224([]byte{seed, 0x04})),
		},
	}
}

func TestSetTransactionMetadataOnlyRecordsCertificatesWithoutUtxos(
	t *testing.T,
) {
	t.Parallel()

	db := openIndexerTestDB(t)

	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	input, err := mockledger.NewSimpleTransactionInput(
		bytes.Repeat([]byte{0x88}, lcommon.Blake2b256Size),
		0,
	)
	require.NoError(t, err)
	cert := testPoolRegistrationCertificate(0x42)
	txBuilder := mockledger.NewTransactionBuilder()
	txBuilder.WithId(bytes.Repeat([]byte{0x42}, lcommon.Blake2b256Size))
	txBuilder.WithType(gledger.TxTypeDijkstra)
	txBuilder.WithValid(true)
	txBuilder.WithInputs(input)
	txBuilder.WithOutputs(output)
	txBuilder.WithCertificates(cert)
	tx, err := txBuilder.Build()
	require.NoError(t, err)

	point := ocommon.Point{
		Slot: 12_345,
		Hash: bytes.Repeat([]byte{0x24}, lcommon.Blake2b256Size),
	}
	require.NoError(t, db.SetTransactionMetadataOnly(
		context.Background(),
		tx,
		point,
		7,
		map[int]uint64{0: 500_000_000},
		nil, 0,
	))

	gotTx, err := db.Metadata().GetTransactionByHash(tx.Hash().Bytes(), nil)
	require.NoError(t, err)
	require.NotNil(t, gotTx)
	require.Equal(t, point.Slot, gotTx.Slot)
	require.Equal(t, uint32(7), gotTx.BlockIndex)

	regs, err := db.Metadata().GetPoolRegistrations(cert.Operator, nil)
	require.NoError(t, err)
	require.Len(t, regs, 1)
	require.Equal(t, cert.VrfKeyHash, regs[0].VrfKeyHash)

	var certCount int64
	raw := rawSQLiteMetadataFixture(t, db)
	require.NoError(t, raw.QueryRow(`
SELECT COUNT(*) FROM certs WHERE transaction_id = ?`,
		gotTx.ID,
	).Scan(&certCount))
	require.Equal(t, int64(1), certCount)

	produced := tx.Produced()
	require.NotEmpty(t, produced)
	gotUtxo, err := db.Metadata().GetUtxo(
		tx.Hash().Bytes(),
		produced[0].Id.Index(),
		nil,
	)
	require.NoError(t, err)
	require.Nil(t, gotUtxo)

	var addressTxCount int64
	require.NoError(t, raw.QueryRow(`
SELECT COUNT(*) FROM address_transaction WHERE transaction_id = ?`,
		gotTx.ID,
	).Scan(&addressTxCount))
	require.Equal(t, int64(0), addressTxCount)
}

type mockBlobStore struct {
	deleteTxErrs     map[string]error
	deleteUtxoErrs   map[string]error
	commitErrs       []error
	deleteTxnIDs     []int
	deleteUtxoTxnIDs []int
	iterator         types.BlobIterator
	txns             []*mockBlobTxn
	utxoData         map[string][]byte
	// syncErr is returned by Sync. syncCount counts calls, and
	// syncAtBlobCommitCount snapshots the blob transaction's commit count as
	// observed from inside Sync, so tests can assert the durability barrier
	// fires after the blob commit rather than before it.
	syncErr               error
	syncCount             int
	syncAtBlobCommitCount int
	// getErr, when set, is returned by Get instead of the default
	// types.ErrBlobKeyNotFound, so a test can simulate a genuine read
	// failure (e.g. a corrupted or unreadable store) distinct from the
	// ordinary "key was never written" case.
	getErr error
	// getErrs, when set, maps one specific key (as a string) to the error
	// Get returns for exactly that key, taking precedence over getErr for
	// that key only. Lets a test simulate a real failure reading one key
	// (e.g. a fallback lookup) while a different key still misses with the
	// ordinary types.ErrBlobKeyNotFound.
	getErrs map[string]error
}

func (m *mockBlobStore) Sync() error {
	m.syncCount++
	if len(m.txns) > 0 {
		m.syncAtBlobCommitCount = m.txns[0].commitCount
	}
	return m.syncErr
}

type mockBlobTxn struct {
	id            int
	commitErr     error
	commitCount   int
	rollbackCount int
}

func (m *mockBlobStore) Close() error {
	return nil
}

func (m *mockBlobStore) DiskSize() (int64, error) {
	return 0, nil
}

func (m *mockBlobStore) NewTransaction(bool) types.Txn {
	txn := &mockBlobTxn{id: len(m.txns) + 1}
	if idx := len(m.txns); idx < len(m.commitErrs) {
		txn.commitErr = m.commitErrs[idx]
	}
	m.txns = append(m.txns, txn)
	return txn
}

func (m *mockBlobStore) Get(_ types.Txn, key []byte) ([]byte, error) {
	if m.getErrs != nil {
		if err, ok := m.getErrs[string(key)]; ok {
			return nil, err
		}
	}
	if m.getErr != nil {
		return nil, m.getErr
	}
	return nil, types.ErrBlobKeyNotFound
}

func (m *mockBlobStore) Set(types.Txn, []byte, []byte) error {
	return nil
}

func (m *mockBlobStore) Delete(types.Txn, []byte) error {
	return nil
}

func (m *mockBlobStore) NewIterator(
	types.Txn,
	types.BlobIteratorOptions,
) types.BlobIterator {
	return m.iterator
}

func (m *mockBlobStore) SetBlock(
	types.Txn,
	uint64,
	[]byte,
	[]byte,
	uint64,
	uint,
	uint64,
	[]byte,
) error {
	return nil
}

func (m *mockBlobStore) GetBlock(
	types.Txn,
	uint64,
	[]byte,
) ([]byte, types.BlockMetadata, error) {
	return nil, types.BlockMetadata{}, types.ErrBlobKeyNotFound
}

func (m *mockBlobStore) DeleteBlock(types.Txn, uint64, []byte, uint64) error {
	return nil
}

func (m *mockBlobStore) TombstoneBlock(types.Txn, uint64, []byte) error {
	return nil
}

func (m *mockBlobStore) GetBlockURL(
	context.Context,
	types.Txn,
	ocommon.Point,
) (types.SignedURL, types.BlockMetadata, error) {
	return types.SignedURL{}, types.BlockMetadata{}, types.ErrBlobKeyNotFound
}

func (m *mockBlobStore) SetUtxo(types.Txn, []byte, uint32, []byte) error {
	return nil
}

func (m *mockBlobStore) GetUtxo(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
) ([]byte, error) {
	if m.utxoData != nil {
		if data, ok := m.utxoData[fmt.Sprintf("%x:%d", txId, outputIdx)]; ok {
			return data, nil
		}
	}
	return nil, types.ErrBlobKeyNotFound
}

func (m *mockBlobStore) DeleteUtxo(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
) error {
	mockTxn, ok := txn.(*mockBlobTxn)
	if !ok {
		return types.ErrTxnWrongType
	}
	m.deleteUtxoTxnIDs = append(m.deleteUtxoTxnIDs, mockTxn.id)
	if err, ok := m.deleteUtxoErrs[fmt.Sprintf("%x:%d", txId, outputIdx)]; ok {
		return err
	}
	return nil
}

func (m *mockBlobStore) SetTx(types.Txn, []byte, []byte) error {
	return nil
}

func (m *mockBlobStore) GetTx(types.Txn, []byte) ([]byte, error) {
	return nil, types.ErrBlobKeyNotFound
}

func (m *mockBlobStore) DeleteTx(txn types.Txn, txHash []byte) error {
	mockTxn, ok := txn.(*mockBlobTxn)
	if !ok {
		return types.ErrTxnWrongType
	}
	m.deleteTxnIDs = append(m.deleteTxnIDs, mockTxn.id)
	if err, ok := m.deleteTxErrs[string(txHash)]; ok {
		return err
	}
	return nil
}

func (m *mockBlobTxn) Commit() error {
	m.commitCount++
	return m.commitErr
}

func (m *mockBlobTxn) Rollback() error {
	m.rollbackCount++
	return nil
}

// TestMithrilTrustBoundarySlotStrictPropagatesReadError guards against
// a real bug: database/lifecycle.Truncate's safety check
// against the Mithril trust boundary used MithrilTrustBoundarySlot, which
// silently treats a failed sync-state read the same as "no boundary
// recorded" (returns 0) — bypassing the safety check entirely on a
// transient storage error instead of refusing the truncate. The strict
// variant must instead propagate the read error so a caller enforcing a
// safety check can fail closed.
func TestMithrilTrustBoundarySlotStrictPropagatesReadError(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	require.NoError(t, closeTestDatabase(db))

	_, err := db.MithrilTrustBoundarySlotStrict(nil)
	require.Error(t, err)
}

// TestMithrilTrustBoundarySlotSwallowsReadError confirms
// MithrilTrustBoundarySlot's existing fail-open contract is unchanged for
// its other caller (the consumed-UTxO recovery heuristic in this same
// file): a failed read still returns 0, not an error.
func TestMithrilTrustBoundarySlotSwallowsReadError(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	require.NoError(t, closeTestDatabase(db))

	require.Zero(t, db.MithrilTrustBoundarySlot(nil))
}

// TestMithrilTrustBoundarySlotStrictPropagatesParseError guards against a
// corrupted persisted boundary being silently treated as "no Mithril
// snapshot was ever imported": database/lifecycle.Truncate relies on
// MithrilTrustBoundarySlotStrict to fail closed, so a malformed stored
// value (not just a read error) must also come back as an error rather
// than (0, nil), or a truncate could proceed past a boundary that is
// actually corrupt/unreadable.
func TestMithrilTrustBoundarySlotStrictPropagatesParseError(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	require.NoError(
		t,
		db.SetChainState(mithrilLedgerSlotSyncKey, "not-a-slot", nil),
	)

	slot, err := db.MithrilTrustBoundarySlotStrict(nil)
	require.Error(t, err)
	require.Zero(t, slot)
}

// TestMithrilTrustBoundarySlotSwallowsParseError confirms
// MithrilTrustBoundarySlot's existing fail-open contract is unchanged for a
// malformed persisted boundary: it must still return 0 with no error, only
// via its logged fail-open path now that the strict variant propagates the
// parse error.
func TestMithrilTrustBoundarySlotSwallowsParseError(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	require.NoError(
		t,
		db.SetChainState(mithrilLedgerSlotSyncKey, "not-a-slot", nil),
	)

	require.Zero(t, db.MithrilTrustBoundarySlot(nil))
}

// TestMithrilTrustBoundarySlotStrictRejectsEmptyRecordedValue covers the gap
// an unparseable value does not: GetSyncState reports an absent key as the
// empty string, so a sync_state row that exists and holds nothing was
// indistinguishable from "no snapshot was ever imported" and returned
// (0, nil). That defeats every fail-closed caller — lifecycle.Truncate would
// enforce no floor, and koiosparity's bootstrap bound would switch itself off
// — at exactly the moment the boundary could not be confirmed. A recorded
// empty value is a malformed boundary, not the absence of one.
func TestMithrilTrustBoundarySlotStrictRejectsEmptyRecordedValue(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	require.NoError(t, db.SetChainState(mithrilLedgerSlotSyncKey, "", nil))

	slot, err := db.MithrilTrustBoundarySlotStrict(nil)
	require.ErrorContains(t, err, "empty value")
	require.Zero(t, slot)
}

// TestMithrilTrustBoundarySlotStrictTreatsAbsentKeyAsNoBoundary is the
// control for the test above: with no sync_state row at all — a genesis-
// synced node — the strict accessor must still report "no boundary
// recorded" rather than erroring, or every such node fails the checks that
// consume it.
func TestMithrilTrustBoundarySlotStrictTreatsAbsentKeyAsNoBoundary(
	t *testing.T,
) {
	t.Parallel()

	db := openTestDB(t)

	slot, err := db.MithrilTrustBoundarySlotStrict(nil)
	require.NoError(t, err)
	require.Zero(t, slot)
}

// TestMithrilTrustBoundarySlotSwallowsEmptyRecordedValue confirms
// MithrilTrustBoundarySlot's fail-open contract is unchanged for a recorded
// empty value now that the strict variant rejects it: the consumed-UTxO
// recovery heuristic must still read 0, not propagate an error.
func TestMithrilTrustBoundarySlotSwallowsEmptyRecordedValue(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	require.NoError(t, db.SetChainState(mithrilLedgerSlotSyncKey, "", nil))

	require.Zero(t, db.MithrilTrustBoundarySlot(nil))
}

func TestDeleteTxBlobsUsesCallerBlobTxn(t *testing.T) {
	t.Parallel()

	store := &mockBlobStore{}
	db := &Database{
		blobRef: newBlobStoreRef(store),
		logger: slog.New(
			slog.NewJSONHandler(
				io.Discard,
				&slog.HandlerOptions{Level: slog.LevelDebug},
			),
		),
	}
	txn := db.Transaction(context.Background(), true)

	txHashes := [][]byte{{0x01}, {0x02}, {0x03}}
	require.NoError(t, deleteTxBlobs(db, txHashes, txn))
	require.Len(t, store.txns, 1)
	require.Equal(t, []int{1, 1, 1}, store.deleteTxnIDs)
	require.Zero(t, store.txns[0].commitCount)
	require.Zero(t, store.txns[0].rollbackCount)

	require.NoError(t, txn.Rollback())
}

func TestDeleteTxBlobsCountsFailedBatchCommit(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	store := &mockBlobStore{commitErrs: []error{errors.New("commit failed")}}
	db := &Database{
		blobRef: newBlobStoreRef(store),
		logger: slog.New(
			slog.NewJSONHandler(
				&logs,
				&slog.HandlerOptions{Level: slog.LevelDebug},
			),
		),
	}

	txHashes := [][]byte{{0x01}, {0x02}, {0x03}}
	err := deleteTxBlobs(db, txHashes, nil)
	require.Error(t, err, "an uncommitted batch leaves unreachable objects")
	require.ErrorIs(t, err, ErrBlobDeleteIncomplete)
	require.Len(t, store.txns, 1)
	require.Equal(t, 1, store.txns[0].commitCount)
	require.Contains(t, logs.String(), "\"failed\":3")
	require.Contains(t, logs.String(), "\"total\":3")
}

// TestDeleteUtxoBlobsCountsFailedBatchCommit injects a UTxO batch commit failure.
// It verifies every uncommitted deletion is included in the aggregate error count.
func TestDeleteUtxoBlobsCountsFailedBatchCommit(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	store := &mockBlobStore{commitErrs: []error{errors.New("commit failed")}}
	db := &Database{
		blobRef: newBlobStoreRef(store),
		logger: slog.New(
			slog.NewJSONHandler(
				&logs,
				&slog.HandlerOptions{Level: slog.LevelDebug},
			),
		),
	}

	utxos := []models.Utxo{
		{TxId: []byte{0x01}, OutputIdx: 0},
		{TxId: []byte{0x02}, OutputIdx: 1},
		{TxId: []byte{0x03}, OutputIdx: 2},
	}
	err := deleteUtxoBlobs(db, utxos, nil)
	require.Error(t, err, "an uncommitted batch leaves unreachable objects")
	require.ErrorIs(t, err, ErrBlobDeleteIncomplete)
	require.Len(t, store.txns, 1)
	require.Equal(t, 1, store.txns[0].commitCount)
	require.Contains(t, logs.String(), "\"failed\":3")
	require.Contains(t, logs.String(), "\"total\":3")
}

// TestTransactionsDeleteRolledbackLogsBlobFailureAndDeletesMetadata injects a transaction blob deletion failure.
// It verifies the failure is logged while rollback metadata cleanup still succeeds.
func TestTransactionsDeleteRolledbackLogsBlobFailureAndDeletesMetadata(
	t *testing.T,
) {
	t.Parallel()

	var logs bytes.Buffer
	logger := slog.New(
		slog.NewJSONHandler(
			&logs,
			&slog.HandlerOptions{Level: slog.LevelDebug},
		),
	)
	txHash := bytes.Repeat([]byte{0x11}, 32)
	dataDir := t.TempDir()
	sqliteStore, err := metadataSqlite.NewSQLStore(
		metadataSqlite.Config{DataDir: dataDir},
		metadata.ProviderDependencies{Logger: logger},
	)
	require.NoError(t, err)
	require.NoError(t, sqliteStore.Start(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, sqliteStore.Close())
	})
	store := &mockBlobStore{
		deleteTxErrs: map[string]error{
			string(txHash): errors.New("delete tx blob failed"),
		},
	}
	db := &Database{
		blobRef:  newBlobStoreRef(store),
		metadata: sqliteStore,
		logger:   logger,
		config:   &Config{DataDir: dataDir, Logger: logger},
	}
	defer func() {
		require.NoError(t, db.Close())
	}()
	raw := rawSQLiteMetadataFixture(t, db)
	_, err = dbtestutil.ExecTransactionInsert(raw,
		`INSERT INTO "transaction" (hash, slot, valid) VALUES (?, ?, ?)`,
		txHash,
		200,
		true,
	)
	require.NoError(t, err)

	require.NoError(
		t,
		db.TransactionsDeleteRolledback(context.Background(), 100, nil),
	)

	var count int64
	require.NoError(t, raw.QueryRow(
		`SELECT COUNT(*) FROM "transaction" WHERE hash = ?`,
		txHash,
	).Scan(&count))
	require.Zero(t, count)
	require.Contains(t, logs.String(), "\"level\":\"WARN\"")
	require.Contains(t, logs.String(), "failed to delete TX blob data")
	require.Contains(t, logs.String(), "\"txHash\"")
	require.Contains(t, logs.String(), "\"total\":1")
}

// TestUtxosDeleteRolledbackLogsBlobFailureAndDeletesMetadata injects a UTxO blob deletion failure.
// It verifies the failure is logged while rollback metadata cleanup still succeeds.
func TestUtxosDeleteRolledbackLogsBlobFailureAndDeletesMetadata(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	logger := slog.New(
		slog.NewJSONHandler(
			&logs,
			&slog.HandlerOptions{Level: slog.LevelDebug},
		),
	)
	txID := bytes.Repeat([]byte{0x22}, 32)
	dataDir := t.TempDir()
	sqliteStore, err := metadataSqlite.NewSQLStore(
		metadataSqlite.Config{DataDir: dataDir},
		metadata.ProviderDependencies{Logger: logger},
	)
	require.NoError(t, err)
	require.NoError(t, sqliteStore.Start(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, sqliteStore.Close())
	})
	store := &mockBlobStore{
		deleteUtxoErrs: map[string]error{
			fmt.Sprintf("%x:%d", txID, 0): errors.New(
				"delete utxo blob failed",
			),
		},
	}
	db := &Database{
		blobRef:  newBlobStoreRef(store),
		metadata: sqliteStore,
		logger:   logger,
		config:   &Config{DataDir: dataDir, Logger: logger},
	}
	defer func() {
		require.NoError(t, db.Close())
	}()
	raw := rawSQLiteMetadataFixture(t, db)
	_, err = raw.Exec(`
INSERT INTO utxo (tx_id, output_idx, added_slot, amount)
VALUES (?, ?, ?, ?)`,
		dbtestutil.TransactionID(t, raw, txID),
		0,
		200,
		"1",
	)
	require.NoError(t, err)

	require.NoError(t, db.UtxosDeleteRolledback(context.Background(), 100, nil))

	var count int64
	require.NoError(t, raw.QueryRow(`
SELECT COUNT(*) FROM utxo WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?) AND output_idx = ?`,
		txID,
		0,
	).Scan(&count))
	require.Zero(t, count)
	require.Contains(t, logs.String(), "\"level\":\"WARN\"")
	require.Contains(t, logs.String(), "failed to delete UTxO blob data")
	require.Contains(t, logs.String(), "\"added_slot\":200")
	require.Contains(t, logs.String(), "\"total\":1")
}

func TestRecoverConsumedUtxoLegacyRawCborWithoutProducerBlockFails(
	t *testing.T,
) {
	t.Parallel()

	db, err := newTestDatabase(t, &Config{DataDir: t.TempDir(), Role: RoleIndexer})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()
	origBlob := db.Blob()
	store := &mockBlobStore{utxoData: make(map[string][]byte)}
	db.SetBlobStore(store)
	if origBlob != nil {
		require.NoError(t, origBlob.Close())
	}

	txId := bytes.Repeat([]byte{0xAB}, 32)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	rawOutput, err := cbor.Encode(output)
	require.NoError(t, err)
	store.utxoData[fmt.Sprintf("%x:%d", txId, 0)] = rawOutput

	txn := db.Transaction(context.Background(), true)
	defer txn.Release()

	_, err = db.recoverConsumedUtxo(
		dbtestutil.NewMockInput(txId, 0),
		txn,
		false,
	)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrUtxoNotFound)
}

// TestRecoveredProducerOnPrimaryChain verifies the membership check that gates
// blob-recovery of consumed inputs (cross-fork splice). A
// producer block that is present in the append-only blob store but is not the
// block indexed on the applied primary chain at its height (an abandoned fork)
// must be reported off-chain, so recoverConsumedUtxo refuses to resurrect it
// for a validated block past the Mithril boundary.
func TestRecoveredProducerOnPrimaryChain(t *testing.T) {
	t.Parallel()

	db, err := newTestDatabase(t, &Config{
		DataDir:              t.TempDir(),
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		StrictUtxoValidation: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	const height = uint64(100)
	canonHash := bytes.Repeat([]byte{0x11}, 32)
	forkHash := bytes.Repeat([]byte{0x22}, 32)
	prevHash := bytes.Repeat([]byte{0x01}, 32)

	create := func(slot uint64, hash []byte) {
		t.Helper()
		txn := db.Transaction(context.Background(), true)
		require.NoError(t, txn.Do(func(itxn *Txn) error {
			return db.BlockCreate(models.Block{
				ID:       height,
				Slot:     slot,
				Hash:     hash,
				PrevHash: prevHash,
				Number:   height,
				Cbor:     []byte{0x80},
			}, itxn)
		}))
		txn.Release()
	}

	// The producer's block ID is supplied by the caller (every recovery path
	// has already loaded the producer), so the check is by ID and hash.
	check := func(producerID uint64, hash []byte) bool {
		t.Helper()
		txn := db.Transaction(context.Background(), true)
		defer txn.Release()
		onChain, cErr := db.recoveredProducerOnPrimaryChain(
			txn, producerID, hash,
		)
		require.NoError(t, cErr)
		return onChain
	}

	// The block currently indexed at this height is on the primary chain.
	create(1000, canonHash)
	require.True(t, check(height, canonHash),
		"canonical producer must be reported on-chain")

	// Index the same height to a different block: the earlier block remains
	// retrievable by point (append-only blob) but is no longer the canonical
	// block at its height, i.e. an abandoned fork.
	create(2000, forkHash)
	require.False(t, check(height, canonHash),
		"abandoned-fork producer (not indexed at its height) must be off-chain")
	require.True(t, check(height, forkHash),
		"the newly indexed block is now the canonical producer")

	// A producer at a height the chain never indexed is off-chain.
	require.False(t, check(height+1, canonHash),
		"producer at an unindexed height must be reported off-chain")
}

// TestSetTransactionRecoveryPopulatesProducerFK verifies that when
// ensureTransactionConsumedUtxos has to recover a missing UTxO row for
// a consumed input, the recovered row carries the producer transaction
// FK. Without this FK, SetUtxosNotDeletedAfterSlot would reanimate the
// row during a rollback, but joins on utxo.transaction_id would silently drop
// it from producer-transaction output lookups.
func TestSetTransactionRecoveryPopulatesProducerFK(t *testing.T) {
	t.Parallel()

	db, err := newTestDatabase(t, &Config{
		Role:    RoleIndexer,
		DataDir: t.TempDir(),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	require.NoError(t, err)
	defer db.Close() //nolint:errcheck

	candidate := findGapConsumeCandidateWithoutCertificates(t)

	// Persist each producer half: the block + blob offsets, plus a
	// metadata Transaction row with its produced UTxOs. We bypass the
	// db.SetTransaction wrapper because the producer's own inputs are
	// not part of this fixture and would force a recovery cascade. We
	// only need the producer's Transaction row and its produced UTxO
	// rows to exist so the consumer's recovery has a real FK target.
	for _, p := range candidate.producers {
		storeBlockOffsetsOnly(t, db, p.block)
		metaTxn := db.MetadataTxn(context.Background(), true)
		producer := p
		require.NoError(
			t,
			metaTxn.Do(func(txn *Txn) error {
				return db.Metadata().SetGapBlockTransaction(
					producer.tx,
					producer.point,
					0,
					nil,
					txn.Metadata(), 0,
				)
			}),
		)
		metaTxn.Release()
	}

	// Snapshot each producer transaction's primary key so we can
	// later assert the recovered UTxOs' FK matches.
	producerIDByHash := make(map[string]uint, len(candidate.producers))
	for _, p := range candidate.producers {
		producerHash := p.tx.Hash().Bytes()
		got, err := db.Metadata().GetTransactionByHash(producerHash, nil)
		require.NoError(t, err)
		require.NotNil(
			t,
			got,
			"producer transaction row must be persisted",
		)
		require.NotZero(t, got.ID)
		producerIDByHash[fmt.Sprintf("%x", producerHash)] = got.ID
	}

	storeBlockOffsetsOnly(t, db, candidate.consumerBlock)

	// Force the recovery path by deleting the metadata Utxo rows for
	// the inputs the consumer is about to spend. The blob store still
	// has their offset references, and the metadata Transaction row
	// for each producer remains intact.
	refs := make([]models.UtxoId, 0, len(candidate.consumerTx.Consumed()))
	for _, input := range candidate.consumerTx.Consumed() {
		refs = append(refs, models.UtxoId{
			Hash: input.Id().Bytes(),
			Idx:  input.Index(),
		})
	}
	metaTxn := db.MetadataTxn(context.Background(), true)
	require.NoError(
		t,
		metaTxn.Do(func(txn *Txn) error {
			return db.Metadata().DeleteUtxos(refs, txn.Metadata())
		}),
	)
	metaTxn.Release()
	for _, input := range candidate.consumerTx.Consumed() {
		utxo, err := db.Metadata().GetUtxoIncludingSpent(
			input.Id().Bytes(),
			input.Index(),
			nil,
		)
		require.NoError(t, err)
		require.Nil(
			t,
			utxo,
			"setup: utxo %s must be deleted to exercise recovery",
			input.String(),
		)
	}

	// SetTransaction on the consumer triggers
	// ensureTransactionConsumedUtxos -> recoverConsumedUtxo for each
	// missing input.
	require.NoError(
		t,
		db.SetTransaction(
			context.Background(),
			candidate.consumerTx,
			candidate.consumerPoint,
			0,
			0,
			nil,
			nil,
			mustBlockOffsets(t, candidate.consumerBlock),
			nil, 0,
		),
	)

	// Each recovered UTxO row must carry the producer transaction FK
	// pointing at the right Transaction.ID.
	for _, input := range candidate.consumerTx.Consumed() {
		producerHash := input.Id().Bytes()
		expectedID, ok := producerIDByHash[fmt.Sprintf("%x", producerHash)]
		require.True(
			t,
			ok,
			"setup: producer hash %x missing from snapshot",
			producerHash,
		)
		utxo, err := db.Metadata().GetUtxoIncludingSpent(
			producerHash,
			input.Index(),
			nil,
		)
		require.NoError(t, err)
		require.NotNil(
			t,
			utxo,
			"recovered UTxO for %s must be present",
			input.String(),
		)
		require.NotNil(
			t,
			utxo.TransactionID,
			"recovered UTxO for %s must carry producer FK so that "+
				"rollback reanimation keeps it visible to joins on "+
				"utxo.transaction_id and Preload(\"Outputs\")",
			input.String(),
		)
		require.Equal(t, expectedID, *utxo.TransactionID)
	}

	// Stronger end-to-end check: rollback past the consumer slot and
	// confirm the producer Transaction's preloaded Outputs include
	// each reanimated row.
	rollbackTxn := db.MetadataTxn(context.Background(), true)
	require.NoError(
		t,
		rollbackTxn.Do(func(txn *Txn) error {
			return db.Metadata().DeleteTransactionsAfterSlot(
				candidate.consumerPoint.Slot-1,
				txn.Metadata(),
			)
		}),
	)
	rollbackTxn.Release()
	rollbackTxn = db.MetadataTxn(context.Background(), true)
	require.NoError(
		t,
		rollbackTxn.Do(func(txn *Txn) error {
			return db.Metadata().SetUtxosNotDeletedAfterSlot(
				candidate.consumerPoint.Slot-1,
				txn.Metadata(),
			)
		}),
	)
	rollbackTxn.Release()
	for _, input := range candidate.consumerTx.Consumed() {
		producer, err := db.Metadata().GetTransactionByHash(
			input.Id().Bytes(),
			nil,
		)
		require.NoError(t, err)
		require.NotNil(t, producer)
		found := false
		for _, out := range producer.Outputs {
			if out.OutputIdx == input.Index() {
				found = true
				break
			}
		}
		require.True(
			t,
			found,
			"after rollback, recovered UTxO for %s must be "+
				"reachable from producer Transaction.Outputs preload",
			input.String(),
		)
	}
}

// TestEnsureTransactionConsumedUtxosStrictAppliedInputConservation covers
// strict at-tip recovery after a consumed UTxO row was pruned. A canonical
// producer may be reconstructed from the retained block/blob data, while the
// primary-chain check still rejects an abandoned-fork producer.
//
// The fixture stages the producers so that recovery from the blob WOULD
// otherwise succeed (blob offsets present, metadata Transaction rows present,
// only the Utxo rows deleted), isolating the new refusal from the pre-existing
// unrecoverable-input behavior in the sibling test below.
func TestEnsureTransactionConsumedUtxosStrictAppliedInputConservation(
	t *testing.T,
) {
	t.Parallel()

	candidate := findGapConsumeCandidateWithoutCertificates(t)

	// newRecoverableDB stages the fixture in a recovery-ready state: producer
	// blocks and their metadata Transaction rows exist, the consumer block's
	// offsets exist, and the producers' Utxo rows are deleted so the consumer's
	// consumed inputs are absent from the metadata store but reconstructable
	// from the blob.
	newRecoverableDB := func(t *testing.T) *Database {
		t.Helper()
		db, err := newTestDatabase(t, &Config{
			Role:    RoleIndexer,
			DataDir: t.TempDir(),
			Logger: slog.New(
				slog.NewTextHandler(io.Discard, nil),
			),
			StrictUtxoValidation: true,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		for _, p := range candidate.producers {
			storeBlockOffsetsOnly(t, db, p.block)
			metaTxn := db.MetadataTxn(context.Background(), true)
			producer := p
			require.NoError(t, metaTxn.Do(func(txn *Txn) error {
				return db.Metadata().SetGapBlockTransaction(
					producer.tx,
					producer.point,
					0,
					nil,
					txn.Metadata(), 0,
				)
			}))
			metaTxn.Release()
		}
		storeBlockOffsetsOnly(t, db, candidate.consumerBlock)

		refs := make([]models.UtxoId, 0, len(candidate.consumerTx.Consumed()))
		for _, input := range candidate.consumerTx.Consumed() {
			refs = append(refs, models.UtxoId{
				Hash: input.Id().Bytes(),
				Idx:  input.Index(),
			})
		}
		metaTxn := db.MetadataTxn(context.Background(), true)
		require.NoError(t, metaTxn.Do(func(txn *Txn) error {
			return db.Metadata().DeleteUtxos(refs, txn.Metadata())
		}))
		metaTxn.Release()
		return db
	}

	setConsumer := func(t *testing.T, db *Database, opts BatchedTxIngestOpts) error {
		t.Helper()
		return db.SetTransactionWithOpts(
			context.Background(),
			candidate.consumerTx,
			candidate.consumerPoint,
			0,
			0,
			nil,
			nil,
			mustBlockOffsets(t, candidate.consumerBlock),
			nil,
			opts,
		)
	}

	t.Run("flag off recovers from blob", func(t *testing.T) {
		t.Parallel()
		db := newRecoverableDB(t)
		require.NoError(t, setConsumer(t, db, BatchedTxIngestOpts{}))
	})

	t.Run(
		"flag on recovers canonical producer past boundary",
		func(t *testing.T) {
			t.Parallel()
			db := newRecoverableDB(t)
			// No mithril_ledger_slot recorded (0): every slot is past the boundary.
			require.NoError(t, setConsumer(t, db, BatchedTxIngestOpts{
				StrictAppliedInputConservation: true,
			}))
			// The block's transaction must persist the recovered row and mark it
			// spent by the consumer, just as if rollback restoration had preserved
			// the row in the first place.
			for _, input := range candidate.consumerTx.Consumed() {
				utxo, err := db.Metadata().GetUtxoIncludingSpent(
					input.Id().Bytes(),
					input.Index(),
					nil,
				)
				require.NoError(t, err)
				require.NotNil(
					t,
					utxo,
					"input %s must be recovered/persisted when its producer is canonical",
					input.String(),
				)
				require.Equal(t, candidate.consumerPoint.Slot, utxo.DeletedSlot)
			}
		},
	)

	t.Run("flag on tolerated at or below boundary", func(t *testing.T) {
		t.Parallel()
		db := newRecoverableDB(t)
		require.NoError(t, db.SetChainState(
			mithrilLedgerSlotSyncKey,
			fmt.Sprintf("%d", candidate.consumerPoint.Slot),
			nil,
		))
		require.NoError(t, setConsumer(t, db, BatchedTxIngestOpts{
			StrictAppliedInputConservation: true,
		}))
	})

	t.Run("flag on inert without StrictUtxoValidation", func(t *testing.T) {
		t.Parallel()
		db, err := newTestDatabase(t, &Config{
			Role:    RoleIndexer,
			DataDir: t.TempDir(),
			Logger: slog.New(
				slog.NewTextHandler(io.Discard, nil),
			),
			StrictUtxoValidation: false,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		for _, p := range candidate.producers {
			storeBlockOffsetsOnly(t, db, p.block)
			metaTxn := db.MetadataTxn(context.Background(), true)
			producer := p
			require.NoError(t, metaTxn.Do(func(txn *Txn) error {
				return db.Metadata().SetGapBlockTransaction(
					producer.tx,
					producer.point,
					0,
					nil,
					txn.Metadata(), 0,
				)
			}))
			metaTxn.Release()
		}
		storeBlockOffsetsOnly(t, db, candidate.consumerBlock)
		refs := make([]models.UtxoId, 0, len(candidate.consumerTx.Consumed()))
		for _, input := range candidate.consumerTx.Consumed() {
			refs = append(refs, models.UtxoId{
				Hash: input.Id().Bytes(),
				Idx:  input.Index(),
			})
		}
		metaTxn := db.MetadataTxn(context.Background(), true)
		require.NoError(t, metaTxn.Do(func(txn *Txn) error {
			return db.Metadata().DeleteUtxos(refs, txn.Metadata())
		}))
		metaTxn.Release()
		require.NoError(t, setConsumer(t, db, BatchedTxIngestOpts{
			StrictAppliedInputConservation: true,
		}))
	})
}

// TestEnsureTransactionConsumedUtxosStrictValidation covers the
// StrictUtxoValidation contract: when a consumed UTxO cannot be recovered from
// either the metadata store or the blob store, StrictUtxoValidation controls
// whether that is a hard error or a silently skipped condition, gated by the
// recorded Mithril trust boundary (blocks past the boundary should have
// complete producer history; blocks at or below it legitimately may not).
func TestEnsureTransactionConsumedUtxosStrictValidation(t *testing.T) {
	t.Parallel()

	candidate := findGapConsumeCandidateWithoutCertificates(t)

	newTestDB := func(t *testing.T, strict bool) *Database {
		t.Helper()
		db, err := newTestDatabase(t, &Config{
			Role:    RoleIndexer,
			DataDir: t.TempDir(),
			Logger: slog.New(
				slog.NewTextHandler(io.Discard, nil),
			),
			StrictUtxoValidation: strict,
		})

		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		// Intentionally do NOT persist candidate.producers, so the
		// consumer's inputs exist in neither the metadata store nor the
		// blob store and recovery is guaranteed to fail.
		storeBlockOffsetsOnly(t, db, candidate.consumerBlock)
		return db
	}

	setTransaction := func(t *testing.T, db *Database) error {
		t.Helper()
		return db.SetTransaction(
			context.Background(),
			candidate.consumerTx,
			candidate.consumerPoint,
			0,
			0,
			nil,
			nil,
			mustBlockOffsets(t, candidate.consumerBlock),
			nil, 0,
		)
	}

	t.Run("disabled preserves silent skip", func(t *testing.T) {
		t.Parallel()
		db := newTestDB(t, false)
		require.NoError(t, setTransaction(t, db))
	})

	t.Run("enabled errors past an unset boundary", func(t *testing.T) {
		t.Parallel()
		db := newTestDB(t, true)
		// No mithril_ledger_slot recorded (0): every slot above it is
		// past the boundary, so the missing input must be a hard error.
		err := setTransaction(t, db)
		require.Error(t, err)
		require.ErrorIs(t, err, ErrUtxoNotFound)
	})

	t.Run(
		"enabled skips at or below the recorded boundary",
		func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t, true)
			// An IndexerDB records its own trust boundary in sync_state.
			require.NoError(
				t,
				db.SetSyncState(
					mithrilLedgerSlotSyncKey,
					fmt.Sprintf("%d", candidate.consumerPoint.Slot),
					nil,
				),
			)
			require.NoError(t, setTransaction(t, db))
		},
	)
}

// TestRecoverConsumedUtxoRefusesOffPrimaryChainProducer is the end-to-end guard
// for the Mode B cross-fork splice: it drives recoverConsumedUtxo
// itself, with a real offset-format blob entry, rather than only the membership
// helper. The append-only blob store keeps abandoned-fork blocks, so an
// offset-format UTxO can still resolve to a producer the applied chain
// abandoned; recovering it for a validated block past the Mithril boundary would
// splice in a UTxO the chain never produced.
//
// The three cases pin that the gate is what decides: a canonical producer gets
// past it, an abandoned one is refused with ErrUtxoNotFound, and with the gate
// off the same abandoned producer gets past it again. "Past the gate" is
// observed as the later, unrelated output-decode failure, so the test needs no
// fabricated ledger CBOR.
func TestRecoverConsumedUtxoRefusesOffPrimaryChainProducer(t *testing.T) {
	t.Parallel()

	db, err := newTestDatabase(t, &Config{
		DataDir:              t.TempDir(),
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		StrictUtxoValidation: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	const (
		producerID   = uint64(500)
		producerSlot = uint64(1_000)
	)
	txId := randomHash(t)
	producerHash := randomHash(t)
	// Block CBOR whose bytes at [1,4) stand in for the output payload. The
	// content only has to be sliceable; the refusal happens before any decode.
	blockCbor := []byte{0x80, 0xa1, 0xb2, 0xc3, 0xd4}
	payloadOffset, payloadLength := uint32(1), uint32(3)

	createBlock := func(hash []byte, slot uint64) {
		t.Helper()
		txn := db.Transaction(context.Background(), true)
		require.NoError(t, txn.Do(func(itxn *Txn) error {
			return db.BlockCreate(models.Block{
				ID:       producerID,
				Slot:     slot,
				Hash:     hash,
				PrevHash: randomHash(t),
				Number:   producerID,
				Cbor:     blockCbor,
				Type:     1,
			}, itxn)
		}))
		txn.Release()
	}

	// The producer block, canonical at its height, plus an offset-format blob
	// entry for the consumed input pointing into it.
	createBlock(producerHash, producerSlot)
	var producerHashArr [32]byte
	copy(producerHashArr[:], producerHash)
	blobTxn := db.BlobTxn(true)
	require.NoError(t, blobTxn.Do(func(itxn *Txn) error {
		return db.Blob().SetUtxo(
			itxn.Blob(), txId, 0,
			EncodeUtxoOffset(&CborOffset{
				BlockSlot:  producerSlot,
				BlockHash:  producerHashArr,
				ByteOffset: payloadOffset,
				ByteLength: payloadLength,
			}),
		)
	}))

	recover := func(enforcePrimaryChain bool) error {
		t.Helper()
		txn := db.Transaction(context.Background(), true)
		defer txn.Release()
		_, rErr := db.recoverConsumedUtxo(
			dbtestutil.NewMockInput(txId, 0), txn, enforcePrimaryChain,
		)
		return rErr
	}

	// Canonical producer: the gate allows it through, and recovery proceeds to
	// the output decode.
	err = recover(true)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrUtxoNotFound,
		"a canonical producer must not be refused by the primary-chain gate")
	require.ErrorContains(t, err, "decode transaction output",
		"recovery should reach the decode step for a canonical producer")

	// Index a different block at the producer's height: the producer is still
	// in the blob and still resolvable by the offset, but is now an abandoned
	// fork.
	createBlock(randomHash(t), producerSlot+1)

	err = recover(true)
	require.ErrorIs(t, err, ErrUtxoNotFound,
		"an abandoned-fork producer must be refused past the trust boundary")
	require.ErrorContains(t, err, "not on the applied primary chain")

	// With the gate off (below the boundary, or the Mithril gap-closure path)
	// the same producer is recovered as before.
	err = recover(false)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrUtxoNotFound,
		"the gate must be the only thing refusing this producer")
	require.ErrorContains(t, err, "decode transaction output")
}

// A consumed output whose offset points into an endorser block's closure is
// recovered from the LeiosDB when the shared blob store has no block there.
func TestRecoverConsumedUtxoReadsLeiosClosure(t *testing.T) {
	t.Parallel()

	db, err := newTestDatabase(t, &Config{
		DataDir: t.TempDir(),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	txId := randomHash(t)
	closureHash := randomHash(t)
	var closureHashArr [32]byte
	copy(closureHashArr[:], closureHash)
	closureSlot := uint64(1_000)
	require.NoError(t, db.PutLeiosClosure(
		closureSlot, closureHash, []byte{0x80, 0xa1, 0xb2, 0xc3, 0xd4},
	))
	blobTxn := db.BlobTxn(true)
	require.NoError(t, blobTxn.Do(func(itxn *Txn) error {
		return db.Blob().SetUtxo(
			itxn.Blob(), txId, 0,
			EncodeUtxoOffset(&CborOffset{
				BlockSlot:  closureSlot,
				BlockHash:  closureHashArr,
				ByteOffset: 1,
				ByteLength: 3,
			}),
		)
	}))

	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	_, err = db.recoverConsumedUtxo(
		dbtestutil.NewMockInput(txId, 0), txn, false,
	)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "load producer block",
		"the closure must resolve the offset")
	require.ErrorContains(t, err, "decode transaction output",
		"recovery should reach the decode step")
}

// A consumed output recovered from an endorser block's closure past the
// Mithril boundary is checked against the ranking block that certifies the
// closure: that block's transaction rows name it, and it must be the block
// indexed at its height.
func TestRecoverConsumedUtxoChecksClosureCertifierOnPrimaryChain(t *testing.T) {
	t.Parallel()

	db, err := newTestDatabase(t, &Config{
		Role:                 RoleIndexer,
		DataDir:              t.TempDir(),
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		StrictUtxoValidation: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	const (
		rankingID   = uint64(500)
		rankingSlot = uint64(1_000)
		closureSlot = uint64(990)
	)
	txId := randomHash(t)
	closureHash := randomHash(t)
	rankingHash := randomHash(t)
	var closureHashArr [32]byte
	copy(closureHashArr[:], closureHash)
	require.NoError(t, db.PutLeiosClosure(
		closureSlot, closureHash, []byte{0x80, 0xa1, 0xb2, 0xc3, 0xd4},
	))
	blobTxn := db.BlobTxn(true)
	require.NoError(t, blobTxn.Do(func(itxn *Txn) error {
		return db.Blob().SetUtxo(
			itxn.Blob(), txId, 0,
			EncodeUtxoOffset(&CborOffset{
				BlockSlot:  closureSlot,
				BlockHash:  closureHashArr,
				ByteOffset: 1,
				ByteLength: 3,
			}),
		)
	}))

	createRanking := func(hash []byte, slot uint64) {
		t.Helper()
		txn := db.Transaction(context.Background(), true)
		require.NoError(t, txn.Do(func(itxn *Txn) error {
			return db.BlockCreate(models.Block{
				ID:       rankingID,
				Slot:     slot,
				Hash:     hash,
				PrevHash: randomHash(t),
				Number:   rankingID,
				Cbor:     []byte{0x80},
				Type:     1,
			}, itxn)
		}))
		txn.Release()
	}
	recoverInput := func() error {
		t.Helper()
		txn := db.Transaction(context.Background(), true)
		defer txn.Release()
		_, rErr := db.recoverConsumedUtxo(
			dbtestutil.NewMockInput(txId, 0), txn, true,
		)
		return rErr
	}

	// No transaction row: the closure has no certifying block on this chain.
	createRanking(rankingHash, rankingSlot)
	err = recoverInput()
	require.ErrorIs(t, err, ErrUtxoNotFound)

	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	input, err := mockledger.NewSimpleTransactionInput(
		bytes.Repeat([]byte{0x88}, lcommon.Blake2b256Size),
		0,
	)
	require.NoError(t, err)
	txBuilder := mockledger.NewTransactionBuilder()
	txBuilder.WithId(txId)
	txBuilder.WithType(gledger.TxTypeDijkstra)
	txBuilder.WithValid(true)
	txBuilder.WithInputs(input)
	txBuilder.WithOutputs(output)
	tx, err := txBuilder.Build()
	require.NoError(t, err)
	require.NoError(t, db.SetTransactionMetadataOnly(
		context.Background(), tx,
		ocommon.Point{Slot: rankingSlot, Hash: rankingHash},
		0, nil, nil, 0,
	))

	err = recoverInput()
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrUtxoNotFound,
		"a closure certified by a primary-chain ranking block must pass")
	require.ErrorContains(t, err, "decode transaction output")

	// The height now indexes another block: the certifying one is abandoned.
	createRanking(randomHash(t), rankingSlot+1)
	err = recoverInput()
	require.ErrorIs(t, err, ErrUtxoNotFound,
		"a closure certified on an abandoned fork must be refused")
	require.ErrorContains(t, err, "not on the applied primary chain")
}

// TestDeleteUtxoBlobsUsesCallerBlobTxn pins that UTxO blob deletes are staged
// in the caller's transaction rather than committed on their own.
//
// UtxosDeleteRolledback deletes blobs before the metadata delete it
// accompanies. Committing the blob deletes separately let a
// successful delete survive the caller's rollback, leaving metadata that points
// at blob data which is already gone.
func TestDeleteUtxoBlobsUsesCallerBlobTxn(t *testing.T) {
	t.Parallel()

	store := &mockBlobStore{}
	db := &Database{
		blobRef: newBlobStoreRef(store),
		logger: slog.New(
			slog.NewJSONHandler(
				io.Discard,
				&slog.HandlerOptions{Level: slog.LevelDebug},
			),
		),
	}
	txn := db.Transaction(context.Background(), true)

	utxos := []models.Utxo{
		{TxId: []byte{0x01}, OutputIdx: 0},
		{TxId: []byte{0x02}, OutputIdx: 1},
		{TxId: []byte{0x03}, OutputIdx: 2},
	}
	require.NoError(t, deleteUtxoBlobs(db, utxos, txn))
	require.Len(
		t,
		store.txns,
		1,
		"the deletes must not open a transaction of their own",
	)
	require.Equal(t, []int{1, 1, 1}, store.deleteUtxoTxnIDs,
		"every delete must run through the caller's transaction")
	require.Zero(t, store.txns[0].commitCount,
		"a staged delete must not be committed before the caller commits")
	require.Zero(t, store.txns[0].rollbackCount)

	// The caller rolls back, so the staged deletes must go with it.
	require.NoError(t, txn.Rollback())
	require.Equal(t, 1, store.txns[0].rollbackCount,
		"the caller's rollback must discard the staged blob deletes")
}

type guardedTestTx struct {
	lcommon.Transaction
	guards []lcommon.Credential
}

func (t guardedTestTx) GuardingCredentials() []lcommon.Credential {
	return t.guards
}

// The script index reads a guarding redeemer's guards from the transaction it
// is handed, so the metadata-only wrapper must still expose them.
func TestMetadataOnlyTransactionExposesGuardingCredentials(t *testing.T) {
	t.Parallel()
	input, err := mockledger.NewSimpleTransactionInput(
		bytes.Repeat([]byte{0x89}, lcommon.Blake2b256Size),
		0,
	)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	tx, err := mockledger.NewTransactionBuilder().
		WithId(bytes.Repeat([]byte{0x43}, lcommon.Blake2b256Size)).
		WithInputs(input).
		WithOutputs(output).
		Build()
	require.NoError(t, err)
	guards := []lcommon.Credential{{
		CredType:   lcommon.CredentialTypeScriptHash,
		Credential: lcommon.NewBlake2b224(bytes.Repeat([]byte{0xb3}, 28)),
	}}
	var wrapped lcommon.Transaction = metadataOnlyTransaction{
		Transaction: guardedTestTx{Transaction: tx, guards: guards},
	}
	guarded, ok := wrapped.(interface {
		GuardingCredentials() []lcommon.Credential
	})
	require.True(t, ok, "wrapper does not expose GuardingCredentials")
	require.Equal(t, guards, guarded.GuardingCredentials())
}
