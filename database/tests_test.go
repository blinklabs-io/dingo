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
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/dbinfo"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/plugin/blob/badger"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

// BenchmarkTransactionCreate benchmarks creating a read-only transaction
func BenchmarkTransactionCreate(b *testing.B) {
	// Create a temporary database
	config := &Config{
		DataDir: "", // In-memory
	}
	db, err := newTestDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	b.ResetTimer() // Reset timer after setup
	for b.Loop() {
		txn := db.Transaction(context.Background(), false)
		if err := txn.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestCloseIsIdempotentWithSizeMetrics(t *testing.T) {
	t.Parallel()

	db, err := newTestDatabase(t, &Config{
		DataDir:      t.TempDir(),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		PromRegistry: prometheus.NewRegistry(),
	})

	require.NoError(t, err)
	require.NotNil(t, db.sizeMetricsStop)

	require.NoError(t, db.Close())
	require.NoError(t, db.Close())
}

// A fully configured first start records the metadata plugin in the data
// directory, where internal/settingsresolve reads it before opening anything.
func TestWriteDBInfoSidecarOnFirstStart(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:        dataDir,
		StorageMode:    "core",
		Network:        "preprod",
		BlobPlugin:     "badger",
		MetadataPlugin: sqlite.ProviderName,
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	info, err := dbinfo.Read(dataDir)
	require.NoError(t, err)
	require.True(t, info.HoldsGates())
	require.Equal(t, "sqlite", info.Plugin())
}

// mithril/sync.go and database/lifecycle/restore.go open a database with a
// Config that never sets MetadataPlugin. Their settings are recorded without
// a plugin, which a later complete start fills in.
func TestWriteDBInfoSidecarSkippedOnPartialConfig(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "core",
		Network:     "preprod",
		// No MetadataPlugin, mirroring the partial-Config callers.
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	info, err := dbinfo.Read(dataDir)
	require.NoError(t, err)
	require.True(t, info.HoldsGates())
	require.Empty(t, info.Plugin())
}

// A v0.94.2 file naming another metadata plugin carries that plugin into the
// settings, so the open is refused and the file still names it.
func TestWriteDBInfoSidecarNeverOverwritesExisting(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	require.NoError(t, dbinfo.Write(dataDir, dbinfo.Info{
		FormatVersion:  dbinfo.ReleasedFormatVersion,
		MetadataPlugin: "postgres",
	}))

	// The file v0.94.2 wrote is read by the database opened as the source
	// of the migration.
	_, err := newTestDatabase(t, &Config{
		DataDir:        dataDir,
		Role:           RoleReleased,
		StorageMode:    "core",
		Network:        "preprod",
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	var settingsErr NodeSettingsError
	require.ErrorAs(t, err, &settingsErr)
	require.Contains(t, settingsErr.Error(), "metadata plugin")

	info, err := dbinfo.Read(dataDir)
	require.NoError(t, err)
	require.Equal(t, "postgres", info.Plugin())
}

// A data directory whose dbinfo file was deleted has lost its settings. The
// blob store's identity shows the database is not fresh, and the metadata
// store holds no settings to move, so the open is refused rather than
// refilled from the current configuration.
func TestDeletedNodeSettingsRefuseTheOpen(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	cfg := &Config{
		DataDir:        dataDir,
		StorageMode:    "core",
		Network:        "preprod",
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	}
	db, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))
	require.NoError(t, os.Remove(filepath.Join(dataDir, dbinfo.FileName)))

	cfg.Network = "preview"
	_, err = newTestDatabase(t, cfg)
	require.ErrorIs(t, err, ErrNodeSettingsMissing)
}

// sidecarTrapPath returns a path that behaves like an unusable data
// directory for dbinfo.Read/Write specifically: a plain file, not a
// directory, so any attempt to read or create a file "inside" it fails with
// ENOTDIR. Config.DataDir is independent of the metadata/blob stores'
// actual directories (newTestDatabaseAt resolves those separately), so this
// lets a test break only the sidecar path without touching the real store.
func sidecarTrapPath(t *testing.T) string {
	t.Helper()
	trap := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(trap, []byte("x"), 0o600))
	return trap
}

// The data directory's dbinfo file is where the ledger's settings live, so
// an open that cannot read or write it fails.
func TestNewDatabaseFailsWhenSidecarCannotBeEstablished(t *testing.T) {
	t.Parallel()

	metaDir := t.TempDir()
	blobDir := t.TempDir()

	_, err := newTestDatabaseAt(t, metaDir, blobDir, &Config{
		DataDir:        sidecarTrapPath(t),
		StorageMode:    "core",
		Network:        "preprod",
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	require.ErrorContains(t, err, "node settings")
}

func TestGenesisTransactionMetadataErrorWithShortHashes(t *testing.T) {
	db := openTestDBWithStorageMode(t, "")
	for _, length := range []int{0, 1, 7, 8, 32} {
		for _, shortTx := range []bool{false, true} {
			t.Run(
				fmt.Sprintf("length_%d/short_tx_%t", length, shortTx),
				func(t *testing.T) {
					txHash := bytes.Repeat([]byte{0xab}, 32)
					blockHash := bytes.Repeat([]byte{0xcd}, 32)
					if shortTx {
						txHash = txHash[:length:length]
					} else {
						blockHash = blockHash[:length:length]
					}
					txn := db.Transaction(context.Background(), true)
					defer txn.Rollback() //nolint:errcheck
					// Keep the blob handle live while the metadata handle fails. This
					// reaches the genesis metadata error wrapper without writing outputs.
					require.NoError(t, txn.Metadata().Rollback())
					var err error
					require.NotPanics(t, func() {
						err = db.SetGenesisTransaction(
							context.Background(),
							txHash,
							blockHash,
							nil,
							nil,
							txn,
						)
					})
					require.ErrorIs(t, err, types.ErrNilTxn)
					require.ErrorContains(
						t,
						err,
						"SetGenesisTransaction failed for tx",
					)
				},
			)
		}
	}
}

// TestSetTransactionBatched_SameBatchProducerSpentViaInFlight ingests a
// producer and the transaction that spends its output into the SAME batch
// accumulator before any flush. When the consumer is processed the output it
// spends exists only in the in-flight accumulator — it has never been written
// to the metadata store. Correct provenance (the produced row ends up present
// and marked spent) proves the in-flight lookup carries same-batch provenance
// without depending on blob/metadata recovery.
func TestSetTransactionBatched_SameBatchProducerSpentViaInFlight(t *testing.T) {
	t.Parallel()

	db := openIndexerTestDB(t)
	candidate := findBatchedCrossBlockSpendCandidate(t)

	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	defer txn.Rollback() //nolint:errcheck

	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.producerTx,
		candidate.producerPoint,
		candidate.producerIdx,
		0,
		nil,
		nil,
		mustBlockOffsets(t, candidate.producerBlock),
		acc,
		txn,
		BatchedTxIngestOpts{},
	))
	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.consumerTx,
		candidate.consumerPoint,
		candidate.consumerIdx,
		0,
		nil,
		nil,
		mustBlockOffsets(t, candidate.consumerBlock),
		acc,
		txn,
		BatchedTxIngestOpts{},
	))
	require.NoError(t, db.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	utxo, err := db.Metadata().GetUtxoIncludingSpent(
		candidate.input.Id().Bytes(),
		candidate.input.Index(),
		nil,
	)
	require.NoError(t, err)
	require.NotNil(
		t,
		utxo,
		"same-batch produced output must be created at flush",
	)
	require.Equal(t, candidate.consumerPoint.Slot, utxo.DeletedSlot)
	require.Equal(
		t,
		candidate.consumerTx.Hash().Bytes(),
		[]byte(utxo.SpentAtTxHash),
	)
}

// TestSetTransactionBatched_CrossBatchProducerResolvesFromDB flushes the
// producer in one batch, then ingests the consumer in a second batch whose
// accumulator does not contain the producer. The spend must resolve through
// the metadata-store fallthrough, exactly as before this optimisation.
func TestSetTransactionBatched_CrossBatchProducerResolvesFromDB(t *testing.T) {
	t.Parallel()

	db := openIndexerTestDB(t)
	candidate := findBatchedCrossBlockSpendCandidate(t)

	// Batch 1: ingest and flush the producer so its output is committed.
	acc1 := db.NewBatchAccumulator()
	txn1 := db.Transaction(context.Background(), true)
	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.producerTx,
		candidate.producerPoint,
		candidate.producerIdx,
		0,
		nil,
		nil,
		mustBlockOffsets(t, candidate.producerBlock),
		acc1,
		txn1,
		BatchedTxIngestOpts{},
	))
	require.NoError(t, db.FlushBatch(acc1, txn1))
	require.NoError(t, txn1.Commit())
	txn1.Release()

	// The producer output is now a committed, live row — not in-flight.
	pre, err := db.Metadata().GetUtxoIncludingSpent(
		candidate.input.Id().Bytes(),
		candidate.input.Index(),
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, pre)
	require.Zero(
		t,
		pre.DeletedSlot,
		"producer output must be live before the consumer batch",
	)

	// Batch 2: a fresh accumulator (empty in-flight index) ingests the
	// consumer; the spend must resolve via the metadata store.
	acc2 := db.NewBatchAccumulator()
	txn2 := db.Transaction(context.Background(), true)
	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.consumerTx,
		candidate.consumerPoint,
		candidate.consumerIdx,
		0,
		nil,
		nil,
		mustBlockOffsets(t, candidate.consumerBlock),
		acc2,
		txn2,
		BatchedTxIngestOpts{},
	))
	require.NoError(t, db.FlushBatch(acc2, txn2))
	require.NoError(t, txn2.Commit())
	txn2.Release()

	post, err := db.Metadata().GetUtxoIncludingSpent(
		candidate.input.Id().Bytes(),
		candidate.input.Index(),
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, post)
	require.Equal(t, candidate.consumerPoint.Slot, post.DeletedSlot)
	require.Equal(
		t,
		candidate.consumerTx.Hash().Bytes(),
		[]byte(post.SpentAtTxHash),
	)
}

// TestSetTransactionBatched_MissingProducerNotFabricated ingests only the
// consumer, with no producer either in-flight or committed. A genuinely
// missing historical producer must not be hidden or fabricated: the in-flight
// optimisation only short-circuits real same-batch producers.
func TestSetTransactionBatched_MissingProducerNotFabricated(t *testing.T) {
	t.Parallel()

	db := openIndexerTestDB(t)
	candidate := findBatchedCrossBlockSpendCandidate(t)

	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	defer txn.Rollback() //nolint:errcheck

	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.consumerTx,
		candidate.consumerPoint,
		candidate.consumerIdx,
		0,
		nil,
		nil,
		mustBlockOffsets(t, candidate.consumerBlock),
		acc,
		txn,
		BatchedTxIngestOpts{},
	))
	require.NoError(t, db.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	utxo, err := db.Metadata().GetUtxoIncludingSpent(
		candidate.input.Id().Bytes(),
		candidate.input.Index(),
		nil,
	)
	require.NoError(t, err)
	require.Nil(
		t,
		utxo,
		"genuinely missing producer must not be hidden or fabricated",
	)
}

// ingestSameBatchProducerConsumer ingests the producer and consumer of the
// candidate through the batched path into one accumulator and flushes.
func ingestSameBatchProducerConsumer(
	t *testing.T,
	db *Database,
	candidate batchedCrossBlockSpendCandidate,
) {
	t.Helper()
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	defer txn.Rollback() //nolint:errcheck
	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.producerTx,
		candidate.producerPoint,
		candidate.producerIdx,
		0, nil, nil,
		mustBlockOffsets(t, candidate.producerBlock),
		acc, txn, BatchedTxIngestOpts{},
	))
	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.consumerTx,
		candidate.consumerPoint,
		candidate.consumerIdx,
		0, nil, nil,
		mustBlockOffsets(t, candidate.consumerBlock),
		acc, txn, BatchedTxIngestOpts{},
	))
	require.NoError(t, db.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())
}

// TestSetTransactionBatched_InFlightDoesNotSkipExistingRowRepair guards the
// resumed-backfill case: when the consumed output already exists in metadata
// as a partially-written spent row (DeletedSlot == consumer slot, SpentAtTxHash
// == nil from a prior partial run) and the producer is re-ingested into the
// same batch (so it is also "in-flight"), the consumer must still backfill the
// spender link. The in-flight short-circuit must run after the existing-row
// repair: the flush's batched spend only spends outputs with no spend row
// and could not fix this row later.
//
// Two passes make the simulation faithful: the first pass ingests normally
// (creating the consumer transaction row that the spend row references), then
// the spend row's spender is cleared to mimic the partial-write state, and the
// second pass must repair it.
func TestSetTransactionBatched_InFlightDoesNotSkipExistingRowRepair(
	t *testing.T,
) {
	t.Parallel()

	db := openIndexerTestDB(t)
	candidate := findBatchedCrossBlockSpendCandidate(t)

	// Pass 1: ingest normally so the output is spent and the consumer tx row
	// exists.
	ingestSameBatchProducerConsumer(t, db, candidate)

	// Mimic a partial prior run: the row stays deleted at the consumer slot
	// but loses its spender hash.
	raw := rawSQLiteMetadataFixture(t, db)
	_, err := raw.Exec(`
UPDATE utxo_spend SET spender_tx_id = NULL
WHERE utxo_id = (SELECT id FROM utxo
  WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?) AND output_idx = ?)`,
		candidate.input.Id().Bytes(),
		candidate.input.Index(),
	)
	require.NoError(t, err)

	pre, err := db.Metadata().GetUtxoIncludingSpent(
		candidate.input.Id().Bytes(), candidate.input.Index(), nil,
	)
	require.NoError(t, err)
	require.NotNil(t, pre)
	require.Equal(t, candidate.consumerPoint.Slot, pre.DeletedSlot)
	require.Nil(t, pre.SpentAtTxHash, "precondition: spender hash cleared")

	// Pass 2: re-ingest. The producer is in-flight again, but because the row
	// already exists the consumer must repair the spender link rather than
	// short-circuit on the in-flight lookup.
	ingestSameBatchProducerConsumer(t, db, candidate)

	post, err := db.Metadata().GetUtxoIncludingSpent(
		candidate.input.Id().Bytes(), candidate.input.Index(), nil,
	)
	require.NoError(t, err)
	require.NotNil(t, post)
	require.Equal(t, candidate.consumerPoint.Slot, post.DeletedSlot)
	require.Equal(
		t,
		candidate.consumerTx.Hash().Bytes(),
		[]byte(post.SpentAtTxHash),
		"spender link must be backfilled for a pre-existing same-slot row",
	)
}

// TestSetGapBlockTransactionPersistsPositionedCertificates verifies that the
// gap-block ingestion path writes the same certificate provenance consumed by
// transaction hydration and account history readers. Both transactions share
// a slot so the history query must use block_index as its tie-breaker, and the
// second write is repeated to cover the certificate upsert path.
func TestSetGapBlockTransactionPersistsPositionedCertificates(t *testing.T) {
	// The seeded inputs have no address, which only an API-mode store
	// requires.
	db := openTestDBWithStorageMode(t, "")

	stakeKey := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x31}, 28))
	credential := lcommon.Credential{
		CredType:   0,
		Credential: stakeKey,
	}

	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)

	buildTransaction := func(seed byte, poolSeed byte) lcommon.Transaction {
		t.Helper()
		input, inputErr := mockledger.NewSimpleTransactionInput(
			bytes.Repeat([]byte{seed + 0x10}, 32),
			0,
		)
		require.NoError(t, inputErr)
		poolKey := lcommon.PoolKeyHash(
			lcommon.NewBlake2b224(bytes.Repeat([]byte{poolSeed}, 28)),
		)
		builder := mockledger.NewTransactionBuilder()
		builder.WithId(bytes.Repeat([]byte{seed}, 32))
		builder.WithInputs(input)
		builder.WithOutputs(output)
		builder.WithCertificates(&lcommon.StakeDelegationCertificate{
			CertType:        uint(lcommon.CertificateTypeStakeDelegation),
			StakeCredential: &credential,
			PoolKeyHash:     poolKey,
		})
		transaction, buildErr := builder.Build()
		require.NoError(t, buildErr)
		return transaction
	}

	const slot = uint64(42_000)
	point := ocommon.Point{
		Slot: slot,
		Hash: bytes.Repeat([]byte{0xA1}, 32),
	}
	late := buildTransaction(0x41, 0x51)
	early := buildTransaction(0x42, 0x52)
	seedInputs := make([]models.Utxo, 0, 2)
	for _, transaction := range []lcommon.Transaction{late, early} {
		input := transaction.Consumed()[0]
		seedInputs = append(seedInputs, models.Utxo{
			TxId:      input.Id().Bytes(),
			OutputIdx: input.Index(),
			AddedSlot: 1,
			Amount:    1_000_000,
		})
	}
	seedTxn := db.MetadataTxn(context.Background(), true)
	require.NoError(t, seedTxn.Do(func(txn *Txn) error {
		return db.Metadata().ImportUtxos(seedInputs, txn.Metadata())
	}))
	seedTxn.Release()

	gapOffsets := func(transaction lcommon.Transaction) *BlockIngestionResult {
		t.Helper()
		var blockHash [32]byte
		copy(blockHash[:], point.Hash)
		var txHash [32]byte
		copy(txHash[:], transaction.Hash().Bytes())
		return &BlockIngestionResult{
			TxOffsets: map[[32]byte]CborOffset{
				txHash: {
					BlockSlot:  slot,
					BlockHash:  blockHash,
					ByteLength: 1,
				},
			},
			UtxoOffsets: map[UtxoRef]CborOffset{
				{TxId: txHash, OutputIdx: 0}: {
					BlockSlot:  slot,
					BlockHash:  blockHash,
					ByteLength: 1,
				},
			},
		}
	}

	// Deliberately ingest the higher block index first. The reader's ordering
	// must come from persisted transaction/certificate positions, not insertion
	// order or SQLite row IDs.
	require.NoError(t, db.SetGapBlockTransaction(
		context.Background(), late, point, 5, nil, gapOffsets(late), nil, 0,
	))
	require.NoError(t, db.SetGapBlockTransaction(
		context.Background(), early, point, 2, nil, gapOffsets(early), nil, 0,
	))
	// Reprocessing the same gap transaction must not duplicate its certificate.
	require.NoError(t, db.SetGapBlockTransaction(
		context.Background(), late, point, 5, nil, gapOffsets(late), nil, 0,
	))

	gotTx, err := db.Metadata().GetTransactionByHash(late.Hash().Bytes(), nil)
	require.NoError(t, err)
	require.NotNil(t, gotTx)
	require.Len(t, gotTx.Certificates, 1)
	require.Equal(t, uint(0), gotTx.Certificates[0].CertIndex)
	require.Equal(t, uint(lcommon.CertificateTypeStakeDelegation), gotTx.Certificates[0].CertType)

	history, err := db.GetAccountDelegationHistoryByCredential(
		context.Background(),
		0,
		stakeKey.Bytes(),
		0,
		0,
		"asc",
		nil,
	)
	require.NoError(t, err)
	require.Len(t, history, 2)
	require.Equal(t, uint32(2), history[0].BlockIndex)
	require.Equal(t, uint32(5), history[1].BlockIndex)
	require.Equal(t, uint32(0), history[0].CertIndex)
	require.Equal(t, uint32(0), history[1].CertIndex)
	require.Equal(t, slot, history[0].AddedSlot)
	require.Equal(t, slot, history[1].AddedSlot)
}

type gapRollbackCandidate struct {
	consumerBlock  models.Block
	consumerPoint  ocommon.Point
	consumerTx     lcommon.Transaction
	producerBlocks []models.Block
}

// gapProducerTx identifies one of the transactions that produced an
// input consumed by a gap-block test candidate. It keeps the producer
// tx and its block point so the test can feed both halves of the
// produce→consume pair through SetGapBlockTransaction.
type gapProducerTx struct {
	block models.Block
	point ocommon.Point
	tx    lcommon.Transaction
}

type gapConsumeCandidate struct {
	consumerBlock models.Block
	consumerPoint ocommon.Point
	consumerTx    lcommon.Transaction
	producers     []gapProducerTx
}

type batchedCrossBlockSpendCandidate struct {
	producerBlock models.Block
	producerPoint ocommon.Point
	producerTx    lcommon.Transaction
	producerIdx   uint32
	consumerBlock models.Block
	consumerPoint ocommon.Point
	consumerTx    lcommon.Transaction
	consumerIdx   uint32
	input         lcommon.TransactionInput
}

func TestSetTransactionRecoversMissingConsumedInputsFromBlob(
	t *testing.T,
) {
	t.Parallel()

	db, err := newTestDatabase(t, &Config{
		Role:    RoleIndexer,
		DataDir: t.TempDir(),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	require.NoError(t, err)
	defer db.Close()

	candidate := findGapRollbackCandidateWithoutCertificates(t)
	for _, block := range candidate.producerBlocks {
		storeBlockOffsetsOnly(t, db, block)
	}
	storeBlockOffsetsOnly(t, db, candidate.consumerBlock)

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
			"expected SetTransaction to recover consumed input %s",
			input.String(),
		)
		require.Equal(t, candidate.consumerPoint.Slot, utxo.DeletedSlot)
		require.Equal(
			t,
			candidate.consumerTx.Hash().Bytes(),
			[]byte(utxo.SpentAtTxHash),
		)
	}
}

var (
	candidateCacheMu sync.Mutex
	candidateCache   = map[string]any{}
)

// memoizedCandidate runs the immutable-testdata scan once per key for the whole
// test binary. Every caller reads the result and none mutates it, so the full
// chain scan need not be repeated by each of the tests that start from it.
func memoizedCandidate[T any](t *testing.T, key string, scan func() T) T {
	t.Helper()
	candidateCacheMu.Lock()
	defer candidateCacheMu.Unlock()
	if v, ok := candidateCache[key]; ok {
		return v.(T)
	}
	v := scan()
	candidateCache[key] = v
	return v
}

func findGapRollbackCandidate(t *testing.T) gapRollbackCandidate {
	return findGapRollbackCandidateMatching(t, false)
}

func findGapRollbackCandidateWithoutCertificates(
	t *testing.T,
) gapRollbackCandidate {
	return findGapRollbackCandidateMatching(t, true)
}

func findGapRollbackCandidateMatching(
	t *testing.T,
	requireNoCertificates bool,
) gapRollbackCandidate {
	t.Helper()
	return memoizedCandidate(
		t,
		fmt.Sprintf("rollback/%t", requireNoCertificates),
		func() gapRollbackCandidate {
			return scanGapRollbackCandidate(t, requireNoCertificates)
		},
	)
}

func scanGapRollbackCandidate(
	t *testing.T,
	requireNoCertificates bool,
) gapRollbackCandidate {
	t.Helper()

	imm, err := immutable.New("immutable/testdata")
	require.NoError(t, err)

	iter, err := imm.BlocksFromPoint(ocommon.Point{})
	require.NoError(t, err)
	defer iter.Close()

	seenOutputs := make(map[string]models.Block)
	for {
		immBlock, err := iter.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
		}
		if immBlock == nil {
			break
		}
		block, err := gledger.NewBlockFromCbor(
			immBlock.Type,
			immBlock.Cbor,
		)
		require.NoError(t, err)
		blockModel := models.Block{
			Slot:     block.SlotNumber(),
			Hash:     block.Hash().Bytes(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
		}
		for _, tx := range block.Transactions() {
			if requireNoCertificates && len(tx.Certificates()) > 0 {
				for _, utxo := range tx.Produced() {
					seenOutputs[inputRefKey(
						utxo.Id.Id().Bytes(),
						utxo.Id.Index(),
					)] = blockModel
				}
				continue
			}
			consumed := tx.Consumed()
			if len(consumed) > 0 {
				producerByPoint := make(map[string]models.Block)
				allEarlier := true
				for _, input := range consumed {
					producerBlock, ok := seenOutputs[inputRefKey(
						input.Id().Bytes(),
						input.Index(),
					)]
					if !ok || producerBlock.Slot >= blockModel.Slot {
						allEarlier = false
						break
					}
					pointKey := fmt.Sprintf(
						"%d:%x",
						producerBlock.Slot,
						producerBlock.Hash,
					)
					producerByPoint[pointKey] = producerBlock
				}
				if allEarlier {
					producerBlocks := make(
						[]models.Block,
						0,
						len(producerByPoint),
					)
					for _, producerBlock := range producerByPoint {
						producerBlocks = append(
							producerBlocks,
							producerBlock,
						)
					}
					return gapRollbackCandidate{
						consumerBlock: blockModel,
						consumerPoint: ocommon.Point{
							Slot: blockModel.Slot,
							Hash: blockModel.Hash,
						},
						consumerTx:     tx,
						producerBlocks: producerBlocks,
					}
				}
			}
			for _, utxo := range tx.Produced() {
				seenOutputs[inputRefKey(
					utxo.Id.Id().Bytes(),
					utxo.Id.Index(),
				)] = blockModel
			}
		}
	}

	t.Fatal("failed to find rollback candidate in immutable testdata")
	return gapRollbackCandidate{}
}

func storeBlockOffsetsOnly(t *testing.T, db *Database, block models.Block) {
	t.Helper()

	offsets := mustBlockOffsets(t, block)
	txn := db.Transaction(context.Background(), true)
	require.NoError(
		t,
		txn.Do(func(txn *Txn) error {
			if err := db.BlockCreate(block, txn); err != nil {
				return err
			}
			blob := txn.DB().Blob()
			for txHash, offset := range offsets.TxOffsets {
				if err := blob.SetTx(
					txn.Blob(),
					txHash[:],
					EncodeTxOffset(&offset),
				); err != nil {
					return err
				}
			}
			for ref, offset := range offsets.UtxoOffsets {
				if err := blob.SetUtxo(
					txn.Blob(),
					ref.TxId[:],
					ref.OutputIdx,
					EncodeUtxoOffset(&offset),
				); err != nil {
					return err
				}
			}
			return nil
		}),
	)
	txn.Release()
}

func mustBlockOffsets(
	t *testing.T,
	block models.Block,
) *BlockIngestionResult {
	t.Helper()

	decodedBlock, err := gledger.NewBlockFromCbor(
		block.Type,
		block.Cbor,
	)
	require.NoError(t, err)
	indexer := NewBlockIndexer(block.Slot, block.Hash)
	offsets, err := indexer.ComputeOffsets(block.Cbor, decodedBlock)
	require.NoError(t, err)
	return &BlockIngestionResult{
		TxOffsets:   offsets.TxOffsets,
		UtxoOffsets: offsets.UtxoOffsets,
		Payloads:    offsets.Payloads,
	}
}

func inputRefKey(txId []byte, outputIdx uint32) string {
	return fmt.Sprintf("%x:%d", txId, outputIdx)
}

// findGapConsumeCandidate walks the immutable testdata and returns a
// produce-then-consume pair where both halves are separately
// addressable transactions: the producer tx(s) that created the
// consumed outputs plus the consumer tx that later spent them in a
// different (later) block. Useful for exercising the full gap-block
// ingestion path through two SetGapBlockTransaction calls.
func findGapConsumeCandidate(t *testing.T) gapConsumeCandidate {
	t.Helper()
	return memoizedCandidate(t, "consume", func() gapConsumeCandidate {
		return scanGapConsumeCandidate(t)
	})
}

func scanGapConsumeCandidate(t *testing.T) gapConsumeCandidate {
	t.Helper()

	imm, err := immutable.New("immutable/testdata")
	require.NoError(t, err)

	iter, err := imm.BlocksFromPoint(ocommon.Point{})
	require.NoError(t, err)
	defer iter.Close()

	type producedEntry struct {
		block models.Block
		point ocommon.Point
		tx    lcommon.Transaction
	}
	produced := make(map[string]producedEntry)

	for {
		immBlock, err := iter.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
		}
		if immBlock == nil {
			break
		}
		block, err := gledger.NewBlockFromCbor(immBlock.Type, immBlock.Cbor)
		require.NoError(t, err)
		blockModel := models.Block{
			Slot:     block.SlotNumber(),
			Hash:     block.Hash().Bytes(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
		}
		blockPoint := ocommon.Point{
			Slot: blockModel.Slot,
			Hash: blockModel.Hash,
		}
		for _, tx := range block.Transactions() {
			consumed := tx.Consumed()
			if len(consumed) > 0 {
				producerByKey := make(
					map[string]gapProducerTx,
				)
				allFound := true
				for _, input := range consumed {
					key := inputRefKey(
						input.Id().Bytes(),
						input.Index(),
					)
					entry, ok := produced[key]
					if !ok || entry.block.Slot >= blockModel.Slot {
						allFound = false
						break
					}
					pKey := fmt.Sprintf(
						"%d:%x:%x",
						entry.block.Slot,
						entry.block.Hash,
						entry.tx.Hash().Bytes(),
					)
					producerByKey[pKey] = gapProducerTx{
						block: entry.block,
						point: entry.point,
						tx:    entry.tx,
					}
				}
				if allFound {
					producers := make(
						[]gapProducerTx,
						0,
						len(producerByKey),
					)
					for _, p := range producerByKey {
						producers = append(producers, p)
					}
					return gapConsumeCandidate{
						consumerBlock: blockModel,
						consumerPoint: blockPoint,
						consumerTx:    tx,
						producers:     producers,
					}
				}
			}
			for _, utxo := range tx.Produced() {
				produced[inputRefKey(
					utxo.Id.Id().Bytes(),
					utxo.Id.Index(),
				)] = producedEntry{
					block: blockModel,
					point: blockPoint,
					tx:    tx,
				}
			}
		}
	}

	t.Fatal("failed to find gap consume candidate in immutable testdata")
	return gapConsumeCandidate{}
}

// findGapConsumeCandidateWithoutCertificates is the cert-free variant
// of findGapConsumeCandidate. It walks the immutable testdata for the
// same produce-then-consume pair, but skips any transaction (in either
// position) that carries certificates so callers can drive the pair
// through SetTransaction with no certDeposits map.
func findGapConsumeCandidateWithoutCertificates(
	t *testing.T,
) gapConsumeCandidate {
	t.Helper()
	return memoizedCandidate(t, "consume-nocert", func() gapConsumeCandidate {
		return scanGapConsumeCandidateWithoutCertificates(t)
	})
}

func scanGapConsumeCandidateWithoutCertificates(
	t *testing.T,
) gapConsumeCandidate {
	t.Helper()

	imm, err := immutable.New("immutable/testdata")
	require.NoError(t, err)

	iter, err := imm.BlocksFromPoint(ocommon.Point{})
	require.NoError(t, err)
	defer iter.Close()

	type producedEntry struct {
		block models.Block
		point ocommon.Point
		tx    lcommon.Transaction
	}
	produced := make(map[string]producedEntry)

	for {
		immBlock, err := iter.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
		}
		if immBlock == nil {
			break
		}
		block, err := gledger.NewBlockFromCbor(immBlock.Type, immBlock.Cbor)
		require.NoError(t, err)
		blockModel := models.Block{
			Slot:     block.SlotNumber(),
			Hash:     block.Hash().Bytes(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
		}
		blockPoint := ocommon.Point{
			Slot: blockModel.Slot,
			Hash: blockModel.Hash,
		}
		for _, tx := range block.Transactions() {
			if len(tx.Certificates()) > 0 {
				// A producer with certs would carry deposit-bearing
				// state we don't want to fixture-up; drop it from
				// both sides by not tracking its outputs and not
				// matching it as a consumer.
				continue
			}
			consumed := tx.Consumed()
			if len(consumed) > 0 {
				producerByKey := make(map[string]gapProducerTx)
				allFound := true
				for _, input := range consumed {
					key := inputRefKey(
						input.Id().Bytes(),
						input.Index(),
					)
					entry, ok := produced[key]
					if !ok || entry.block.Slot >= blockModel.Slot {
						allFound = false
						break
					}
					pKey := fmt.Sprintf(
						"%d:%x:%x",
						entry.block.Slot,
						entry.block.Hash,
						entry.tx.Hash().Bytes(),
					)
					producerByKey[pKey] = gapProducerTx{
						block: entry.block,
						point: entry.point,
						tx:    entry.tx,
					}
				}
				if allFound {
					producers := make(
						[]gapProducerTx,
						0,
						len(producerByKey),
					)
					for _, p := range producerByKey {
						producers = append(producers, p)
					}
					return gapConsumeCandidate{
						consumerBlock: blockModel,
						consumerPoint: blockPoint,
						consumerTx:    tx,
						producers:     producers,
					}
				}
			}
			for _, utxo := range tx.Produced() {
				produced[inputRefKey(
					utxo.Id.Id().Bytes(),
					utxo.Id.Index(),
				)] = producedEntry{
					block: blockModel,
					point: blockPoint,
					tx:    tx,
				}
			}
		}
	}

	t.Fatal(
		"failed to find cert-free gap consume candidate in immutable testdata",
	)
	return gapConsumeCandidate{}
}

func findBatchedCrossBlockSpendCandidate(
	t *testing.T,
) batchedCrossBlockSpendCandidate {
	t.Helper()
	return memoizedCandidate(
		t,
		"cross-block-spend",
		func() batchedCrossBlockSpendCandidate {
			return scanBatchedCrossBlockSpendCandidate(t)
		},
	)
}

func scanBatchedCrossBlockSpendCandidate(
	t *testing.T,
) batchedCrossBlockSpendCandidate {
	t.Helper()

	imm, err := immutable.New("immutable/testdata")
	require.NoError(t, err)

	iter, err := imm.BlocksFromPoint(ocommon.Point{})
	require.NoError(t, err)
	defer iter.Close()

	type producedEntry struct {
		block models.Block
		point ocommon.Point
		tx    lcommon.Transaction
		idx   uint32
	}
	prevProduced := make(map[string]producedEntry)

	for {
		immBlock, err := iter.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
		}
		if immBlock == nil {
			break
		}
		block, err := gledger.NewBlockFromCbor(immBlock.Type, immBlock.Cbor)
		require.NoError(t, err)
		blockModel := models.Block{
			Slot:     block.SlotNumber(),
			Hash:     block.Hash().Bytes(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
		}
		blockPoint := ocommon.Point{
			Slot: blockModel.Slot,
			Hash: blockModel.Hash,
		}

		for idx, tx := range block.Transactions() {
			if len(tx.Certificates()) > 0 {
				continue
			}
			for _, input := range tx.Consumed() {
				entry, ok := prevProduced[inputRefKey(
					input.Id().Bytes(),
					input.Index(),
				)]
				if !ok {
					continue
				}
				return batchedCrossBlockSpendCandidate{
					producerBlock: entry.block,
					producerPoint: entry.point,
					producerTx:    entry.tx,
					producerIdx:   entry.idx,
					consumerBlock: blockModel,
					consumerPoint: blockPoint,
					consumerTx:    tx,
					consumerIdx:   uint32(idx),
					input:         input,
				}
			}
		}

		prevProduced = make(map[string]producedEntry)
		for idx, tx := range block.Transactions() {
			if len(tx.Certificates()) > 0 {
				continue
			}
			for _, utxo := range tx.Produced() {
				prevProduced[inputRefKey(
					utxo.Id.Id().Bytes(),
					utxo.Id.Index(),
				)] = producedEntry{
					block: blockModel,
					point: blockPoint,
					tx:    tx,
					idx:   uint32(idx),
				}
			}
		}
	}

	t.Fatal(
		"failed to find previous-block spend candidate in immutable testdata",
	)
	return batchedCrossBlockSpendCandidate{}
}

func TestPhase1PersistsNetworkMagicOnFirstStart(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:      dataDir,
		StorageMode:  "core",
		Network:      "preprod",
		NetworkMagic: 1,
	})
	require.NoError(t, err)
	gates, err := db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, "1", gates["network_magic"])
	require.NoError(t, closeTestDatabase(db))
}

func TestPhase1RejectsNetworkMagicChange(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:      dataDir,
		StorageMode:  "core",
		Network:      "preprod",
		NetworkMagic: 1,
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	_, err = newTestDatabase(t, &Config{
		DataDir:      dataDir,
		StorageMode:  "core",
		Network:      "preprod",
		NetworkMagic: 2,
	})
	var settingsErr NodeSettingsError
	require.True(t, errors.As(err, &settingsErr))
	require.Contains(t, settingsErr.Error(), "network magic")
}

// TestPhase1RecordsNoStartEraAndRejectsLaterDijkstra pins the fix for the
// common case a database that ran with no start era override previously
// recorded nothing at all for the gate (phase1GateValues emitted "" and
// FrozenFillOnce's first-start rule skips writing an empty configured
// value), so a later --start-era dijkstra against that same database was
// silently accepted as a first-time fill instead of rejected as the
// consensus-affecting flip the gate exists to freeze. A full caller (one
// that sets MetadataPlugin, distinguishing it from mithril/sync.go's and
// restore.go's partial reopen) must now persist nodesettings.NoStartEra
// instead, so the comparison actually happens on the next open.
func TestPhase1RecordsNoStartEraAndRejectsLaterDijkstra(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:        dataDir,
		StorageMode:    "core",
		Network:        "preprod",
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	require.NoError(t, err)
	gates, err := db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, nodesettings.NoStartEra, gates["start_era"])
	require.NoError(t, closeTestDatabase(db))

	_, err = newTestDatabase(t, &Config{
		DataDir:        dataDir,
		StorageMode:    "core",
		Network:        "preprod",
		StartEra:       "dijkstra",
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	var settingsErr NodeSettingsError
	require.True(t, errors.As(err, &settingsErr))
	require.Contains(t, settingsErr.Error(), "dijkstra")
}

// TestPhase1AllowsAPIToCore pins the round-3 fix for a latch write that
// was silently discarded: reopened.StorageMode() alone (the original
// assertion here) reads back d.config, not the persisted row, so it
// passes vacuously even when the write never reached the store -- which is
// exactly what happened before node_settings_gate became authoritative
// for storage_mode (see persistedGateValues's doc comment). This asserts
// the actual persisted gate value instead, and additionally that the
// latch really did latch: a further reopen as "api" must now be rejected,
// which is the behavior the whole test is meant to pin and which nothing
// here previously asserted.
func TestPhase1AllowsAPIToCore(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "api",
		Network:     "preprod",
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	reopened, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "core",
		Network:     "preprod",
	})
	require.NoError(t, err)
	gates, err := reopened.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, "core", gates["storage_mode"])
	require.NoError(t, closeTestDatabase(reopened))

	_, err = newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "api",
		Network:     "preprod",
	})
	var settingsErr NodeSettingsError
	require.True(t, errors.As(err, &settingsErr))
}

// TestPhase1LatchAndNetworkFillTogether: when storage_mode latches (api ->
// core) and network is filled for the first time on the same open, both
// gates are recorded.
func TestPhase1LatchAndNetworkFillTogether(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "api",
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	reopened, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "core",
		Network:     "preprod",
	})
	require.NoError(t, err)
	gates, err := reopened.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, "core", gates["storage_mode"])
	require.Equal(t, "preprod", gates["network"])
	require.NoError(t, closeTestDatabase(reopened))
}

// TestPhase1SkipsPartialConfigWithoutTripping guards the regression found
// while auditing mithril/sync.go and database/lifecycle/restore.go: both
// reopen an existing database with only DataDir/Logger/StorageMode/Network
// set, since their config types (mithril.SyncConfig, the restore Manifest)
// carry nothing else. A database first opened with a fuller config must
// still be reopenable that way -- every gate the partial reopen cannot
// supply (NetworkMagic, BlobPlugin, MetadataPlugin, all opt-in-absent) or
// cannot express as "unknown" via its own zero value (StartEra, whose
// FrozenFillOnce class treats an empty configured value as "not known on
// this path") must be skipped rather than compared, not silently rejected.
// This is also why no bool-derived gate -- the two validation taints, and
// history_expiry_active -- lives in phase1GateValues: a bool has no such
// "unknown" state, so they all belong to phase 2 instead (see
// TestPhase1SkipsHistoryExpiryGateOnPartialReopen for the regression this
// specifically guards for history_expiry_active).
func TestPhase1SkipsPartialConfigWithoutTripping(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:              dataDir,
		StorageMode:          "core",
		Network:              "preprod",
		NetworkMagic:         1,
		StartEra:             "dijkstra",
		StrictUtxoValidation: true,
		BlobPlugin:           "badger",
		MetadataPlugin:       "sqlite",
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	reopened, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "core",
		Network:     "preprod",
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(reopened))
}

// TestPhase1SkipsHistoryExpiryGateOnPartialReopen pins the regression found
// while auditing mithril/sync.go and database/lifecycle/restore.go for
// history_expiry_active specifically: database.Config has no
// HistoryExpiryActive field (its LatchBool gate is phase 2's
// responsibility, written by EnforceNodeSettings once a full node has
// started with expiry on), so a database that persisted
// history_expiry_active = "on" from an earlier full-config open must still
// be reopenable through a partial Config carrying only
// DataDir/Logger/StorageMode/Network -- the shape mithril/sync.go:1200 and
// database/lifecycle/restore.go:609 use. Before the fix, computing "off"
// from the field's zero value on that reopen would trip LatchBool's
// "cannot be turned off once enabled" mismatch, which is exactly the
// regression this guards.
func TestPhase1SkipsHistoryExpiryGateOnPartialReopen(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "core",
		Network:     "preprod",
	})
	require.NoError(t, err)
	// Simulate a database that previously ran with history expiry enabled:
	// there is no phase-1 Config field to drive this through, so persist the
	// gate directly the way phase 2's write path eventually will.
	require.NoError(t, db.SetNodeSettingsGates(context.Background(),
		nodesettings.Values{"history_expiry_active": nodesettings.LatchOn},
	))
	require.NoError(t, closeTestDatabase(db))

	reopened, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "core",
		Network:     "preprod",
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(reopened))
}

// TestPhase1ConcurrentFirstOpenOneWinnerOneMismatch: an IndexerDB on a
// server provider is shared across processes, so a gate's first write can
// race a second opener's. Two IndexerDBs race to open against the same
// metadata directory, each over its own blob store so Badger's lock stays
// out of it, with different NetworkMagic. Exactly one wins the first write;
// the other observes the winner's value and fails on its own configuration.
func TestPhase1ConcurrentFirstOpenOneWinnerOneMismatch(t *testing.T) {
	t.Parallel()

	for i := range 5 {
		// Not t.Parallel: each iteration races two openers, and running the
		// iterations together starves them into mutual failures under load.
		t.Run(fmt.Sprintf("iteration_%d", i), func(t *testing.T) {
			metaDir := t.TempDir()
			blobDirA := t.TempDir()
			blobDirB := t.TempDir()

			var wg sync.WaitGroup
			var errA, errB error
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, errA = newTestDatabaseAt(t, metaDir, blobDirA, &Config{
					DataDir:      metaDir,
					Role:         RoleIndexer,
					StorageMode:  "api",
					Network:      "preprod",
					NetworkMagic: 1,
				})
			}()
			go func() {
				defer wg.Done()
				_, errB = newTestDatabaseAt(t, metaDir, blobDirB, &Config{
					DataDir:      metaDir,
					Role:         RoleIndexer,
					StorageMode:  "api",
					Network:      "preprod",
					NetworkMagic: 2,
				})
			}()
			wg.Wait()

			// Exactly one opener must win: the other's differing
			// NetworkMagic must be rejected as a mismatch against whatever
			// the winner actually persisted, never silently accepted or
			// silently overwritten.
			require.True(
				t,
				(errA == nil) != (errB == nil),
				"exactly one concurrent first-open must succeed: errA=%v errB=%v",
				errA,
				errB,
			)
			var settingsErr NodeSettingsError
			if errA != nil {
				require.True(t, errors.As(errA, &settingsErr))
				require.Contains(t, settingsErr.Error(), "network magic")
			} else {
				require.True(t, errors.As(errB, &settingsErr))
				require.Contains(t, settingsErr.Error(), "network magic")
			}
		})
	}
}

// A proposal for epoch 0, made during epoch 0 before its slot of no return, is
// a current proposal the reference adopts at the boundary into epoch 1. Both
// transaction ingestion paths must store it.
func TestSetTransactionStoresEpochZeroProposals(t *testing.T) {
	t.Parallel()
	updateCbor, err := cbor.Encode(map[uint64]any{0: 200})
	require.NoError(t, err)
	var update shelley.ShelleyProtocolParameterUpdate
	_, err = cbor.Decode(updateCbor, &update)
	require.NoError(t, err)
	genesis := lcommon.Blake2b224{0x42}
	updates := map[lcommon.Blake2b224]lcommon.ProtocolParameterUpdate{
		genesis: update,
	}
	requireStored := func(t *testing.T, db *Database) {
		t.Helper()
		rows, err := db.Metadata().GetPParamUpdates(0, nil)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Equal(t, genesis.Bytes(), rows[0].GenesisHash)
		require.Equal(t, uint64(0), rows[0].Epoch)
		require.Equal(t, update.Cbor(), rows[0].Cbor)
	}

	t.Run("block", func(t *testing.T) {
		t.Parallel()
		db := openIndexerTestDB(t)
		candidate := findGapRollbackCandidateWithoutCertificates(t)
		for _, block := range candidate.producerBlocks {
			storeBlockOffsetsOnly(t, db, block)
		}
		storeBlockOffsetsOnly(t, db, candidate.consumerBlock)
		require.True(t, candidate.consumerTx.IsValid())
		require.NoError(t, db.SetTransaction(
			context.Background(),
			candidate.consumerTx,
			candidate.consumerPoint,
			0,
			0,
			updates,
			nil,
			testPayloadOffsets(t, db, mustBlockOffsets(t, candidate.consumerBlock)),
			nil, 0,
		))
		requireStored(t, db)
	})

	t.Run("batch", func(t *testing.T) {
		t.Parallel()
		db := openIndexerTestDB(t)
		candidate := findBatchedCrossBlockSpendCandidate(t)
		stagedProducer(t, db, candidate)
		require.True(t, candidate.producerTx.IsValid())
		acc := db.NewBatchAccumulator()
		txn := db.Transaction(context.Background(), true)
		defer txn.Release()
		defer txn.Rollback() //nolint:errcheck
		require.NoError(
			t,
			db.SetTransactionBatchedWithOpts(
				context.Background(),
				candidate.producerTx,
				candidate.producerPoint,
				candidate.producerIdx,
				0,
				updates,
				nil,
				testPayloadOffsets(t, db, mustBlockOffsets(t, candidate.producerBlock)),
				acc,
				txn,
				BatchedTxIngestOpts{},
			),
		)
		require.NoError(t, db.FlushBatch(acc, txn))
		require.NoError(t, txn.Commit())
		requireStored(t, db)
	})
}

// rawSQLiteMetadataFixture is intentionally test-only. Production callers use
// the metadata contract; tests that must seed impossible/interrupted states
// can inspect the database without requiring a DB() escape hatch on Store.
func rawSQLiteMetadataFixture(
	t *testing.T,
	db *Database,
) *sql.DB {
	t.Helper()
	raw, err := sql.Open(
		"sqlite",
		"file:"+filepath.Join(db.DataDir(), "metadata.sqlite")+
			"?_pragma=busy_timeout(30000)&_pragma=foreign_keys(1)"+
			"&_pragma=synchronous(OFF)",
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, raw.Close())
	})
	return raw
}

func newSettingsTestDB(
	t *testing.T,
	dataDir, storageMode, network string,
) (*Database, error) {
	t.Helper()
	return newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: storageMode,
		Network:     network,
		Logger:      slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
}

func TestNodeSettingsRejectStorageModeChange(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()

	db, err := newSettingsTestDB(t, dataDir, "core", "preview")
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	// Change storage mode → error
	db, err = newSettingsTestDB(t, dataDir, "api", "preview")
	require.Error(t, err)
	var nsErr NodeSettingsError
	require.True(t, errors.As(err, &nsErr))
	require.Len(t, nsErr.Mismatches, 1)
	require.Contains(t, nsErr.Mismatches[0], "storage mode")
	if db != nil {
		require.NoError(t, closeTestDatabase(db))
	}
}

func TestNodeSettingsRejectNetworkChange(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()

	db, err := newSettingsTestDB(t, dataDir, "core", "preview")
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	// Change network → error
	db, err = newSettingsTestDB(t, dataDir, "core", "mainnet")
	require.Error(t, err)
	var nsErr NodeSettingsError
	require.True(t, errors.As(err, &nsErr))
	require.Len(t, nsErr.Mismatches, 1)
	require.Contains(t, nsErr.Mismatches[0], "network")
	if db != nil {
		require.NoError(t, closeTestDatabase(db))
	}
}

func TestNodeSettingsAllowOpenWithoutConfiguredNetwork(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()

	db, err := newSettingsTestDB(t, dataDir, "core", "preview")
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	db, err = newSettingsTestDB(t, dataDir, "core", "")
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))
}

func TestNodeSettingsAllowDeferredNetworkInitialization(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()

	db, err := newSettingsTestDB(t, dataDir, "core", "")
	require.NoError(t, err)

	s, err := db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, "core", s["storage_mode"])
	require.Equal(t, "", s["network"])
	require.NoError(t, closeTestDatabase(db))

	db, err = newSettingsTestDB(t, dataDir, "core", "preview")
	require.NoError(t, err)

	s, err = db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, "core", s["storage_mode"])
	require.Equal(t, "preview", s["network"])
	require.NoError(t, closeTestDatabase(db))
}

func TestNodeSettingsRejectStorageModeChangeWhenNetworkUnset(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()

	db, err := newSettingsTestDB(t, dataDir, "core", "")
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	db, err = newSettingsTestDB(t, dataDir, "api", "")
	require.Error(t, err)
	var nsErr NodeSettingsError
	require.True(t, errors.As(err, &nsErr))
	require.Len(t, nsErr.Mismatches, 1)
	require.Contains(t, nsErr.Mismatches[0], "storage mode")
	if db != nil {
		require.NoError(t, closeTestDatabase(db))
	}
}

func TestNodeSettingsRejectBothChanged(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()

	db, err := newSettingsTestDB(t, dataDir, "core", "preview")
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	// Change both → error with 2 mismatches
	db, err = newSettingsTestDB(t, dataDir, "api", "mainnet")
	require.Error(t, err)
	var nsErr NodeSettingsError
	require.True(t, errors.As(err, &nsErr))
	require.Len(t, nsErr.Mismatches, 2)
	if db != nil {
		require.NoError(t, closeTestDatabase(db))
	}
}

func TestNodeSettingsAPIMode(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()

	// First open with "api" + "mainnet"
	db, err := newSettingsTestDB(t, dataDir, "api", "mainnet")
	require.NoError(t, err)

	s, err := db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, "api", s["storage_mode"])
	require.Equal(t, "mainnet", s["network"])
	require.NoError(t, closeTestDatabase(db))

	// Reopen: succeeds
	db, err = newSettingsTestDB(t, dataDir, "api", "mainnet")
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))

	// Downgrade to core is a permitted one-way latch
	db, err = newSettingsTestDB(t, dataDir, "core", "mainnet")
	require.NoError(t, err)
	require.Equal(t, "core", db.StorageMode())
	require.NoError(t, closeTestDatabase(db))
}

var testDatabaseHosts sync.Map

func newTestDatabase(
	tb testing.TB,
	config *Config,
) (*Database, error) {
	tb.Helper()
	return newTestDatabaseWithHost(tb, config, false)
}

// newTestDatabaseWithRunMode builds a test database whose blob store is
// resolved with the given run mode. It exists because the badger plugin
// switches block metadata to a compact binary encoding for run mode
// "serve" or "leios" with storage mode "core", and nothing else in these
// tests reaches that encoding.
func newTestDatabaseWithRunMode(
	tb testing.TB,
	config *Config,
	runMode string,
) (*Database, error) {
	tb.Helper()
	return newTestDatabaseWithHostRunMode(tb, config, false, runMode)
}

// newTestDatabaseWithHost registers the badger and sqlite providers,
// resolves the blob and metadata stores from config, and calls New. With
// keepOnError false a database New returns beside an error is closed, through
// a host stop, and discarded.
func newTestDatabaseWithHost(
	tb testing.TB,
	config *Config,
	keepOnError bool,
) (*Database, error) {
	tb.Helper()
	return newTestDatabaseWithHostRunMode(tb, config, keepOnError, "")
}

func newTestDatabaseWithHostRunMode(
	tb testing.TB,
	config *Config,
	keepOnError bool,
	runMode string,
) (*Database, error) {
	return newTestDatabaseWithBlobConfig(
		tb, config, keepOnError, runMode, testutil.BadgerBlobConfig(),
	)
}

// newTestDatabaseWithBlobConfig is newTestDatabaseWithHostRunMode with an
// explicit badger provider config, for tests that need a store of a specific
// size.
func newTestDatabaseWithBlobConfig(
	tb testing.TB,
	config *Config,
	keepOnError bool,
	runMode string,
	blobConfig map[string]any,
) (*Database, error) {
	tb.Helper()
	if config == nil {
		config = DefaultConfig
	}
	seedMigratedMetadata(tb, config.DataDir, config.StorageMode)
	host := plugin.NewHost()
	if err := badger.RegisterProvider(host); err != nil {
		return nil, err
	}
	blobStore, err := plugin.Resolve[blob.BlobStore](
		context.Background(), host,
		plugin.CapabilityStorageBlob, "badger", blobConfig,
		blob.ProviderDependencies{
			DataDir: config.DataDir, StorageMode: config.StorageMode,
			RunMode: runMode,
			Logger:  config.Logger, PromRegistry: config.PromRegistry,
		},
	)
	if err != nil {
		return nil, err
	}
	var metadataStore metadata.MetadataStore
	if config.Role != "" {
		if config.DataDir == "" {
			err = registerMigratedMemoryProvider(host)
		} else {
			err = sqlite.RegisterProvider(host)
		}
		if err != nil {
			_ = host.Stop(context.Background())
			return nil, err
		}
		metadataStore, err = plugin.Resolve[metadata.MetadataStore](
			context.Background(), host,
			plugin.CapabilityStorageMetadata, "sqlite", nil,
			metadata.ProviderDependencies{
				DataDir: config.DataDir, StorageMode: config.StorageMode,
				Logger: config.Logger, PromRegistry: config.PromRegistry,
			},
		)
		if err != nil {
			_ = host.Stop(context.Background())
			return nil, err
		}
	}
	db, dbErr := New(
		context.Background(),
		config,
		Stores{Blob: blobStore, Metadata: metadataStore},
	)
	if db == nil || (dbErr != nil && !keepOnError) {
		_ = host.Stop(context.Background())
		return nil, dbErr
	}
	testDatabaseHosts.Store(db, host)
	tb.Cleanup(func() {
		if closeErr := closeTestDatabase(db); closeErr != nil {
			tb.Errorf("close test database runtime: %v", closeErr)
		}
	})
	return db, dbErr
}

func closeTestDatabase(db *Database) error {
	if db == nil {
		return nil
	}
	err := db.Close()
	if hostValue, ok := testDatabaseHosts.LoadAndDelete(db); ok {
		err = errors.Join(
			err,
			hostValue.(*plugin.Host).Stop(context.Background()),
		)
	}
	return err
}

// erroringMetadata wraps a real MetadataStore and returns injectErr from
// SetTransaction and SetTransactionBatched. Every other method delegates
// to the embedded real store unchanged (via interface embedding), so the
// production paths' pre-metadata prerequisites (blob writes, offset
// lookups, consumed-input recovery, batch accumulator lifecycle) work
// exactly as they do at runtime — only the final metadata-write step is
// forced to fail with a known inner error.
//
// This is the harness that turns this test file into an integration test
// of the three real wrap sites, rather than a same-file duplication of
// the format strings.
type erroringMetadata struct {
	metadata.MetadataStore
	injectErr error
}

func (e *erroringMetadata) SetTransaction(
	tx lcommon.Transaction,
	point ocommon.Point,
	idx uint32,
	certDeposits map[int]uint64,
	skipWithdrawalWitness bool,
	txn types.Txn,
	protocolMajor uint64,
) error {
	return e.injectErr
}

func (e *erroringMetadata) SetTransactionLeiosClosure(
	tx lcommon.Transaction,
	point ocommon.Point,
	idx uint32,
	certDeposits map[int]uint64,
	skipWithdrawalWitness bool,
	txn types.Txn,
	protocolMajor uint64,
) error {
	return e.injectErr
}

func (e *erroringMetadata) SetTransactionBatched(
	tx lcommon.Transaction,
	point ocommon.Point,
	idx uint32,
	certDeposits map[int]uint64,
	skipWithdrawalWitness bool,
	acc types.MetadataBatchAccumulator,
	txn types.Txn,
	protocolMajor uint64,
) error {
	return e.injectErr
}

// TestSetTransactionMetadataErrorWrap_ProductionPaths exercises the three
// public entry points whose error wraps this commit changed:
//
//   - database.SetTransactionBatched → wrap at batch.go
//     ("set transaction metadata for tx %s (batch idx %d, slot %d): %w")
//   - database.SetTransaction → wrap at transaction.go
//     ("set transaction metadata for tx %s (block idx %d, slot %d): %w")
//   - database.SetTransactionMetadataOnly → wrap at transaction.go
//     ("set transaction metadata only for tx %s (block idx %d, slot %d): %w")
//
// The metadata plugin is a real SQLite store from openTestDB, then wrapped
// with erroringMetadata so the final metadata write returns a known inner
// error. Everything upstream of the metadata call — blob offset writes,
// consumed-input recovery, batch accumulator lifecycle — runs against the
// real code as it does in production.
//
// If any production wrap loses the tx hash, index, slot, inner-error text,
// or the errors.Is chain, this test fails loudly. If a production message
// drifts (e.g. "batch idx" → "batch index"), this test fails loudly.
func TestSetTransactionMetadataErrorWrap_ProductionPaths(t *testing.T) {
	t.Parallel()

	// Inner error mimics the real failure that motivated the wrap.
	inner := errors.New(
		"pool reward account: pool cert reward_account: got 2 bytes, want 29",
	)

	db := openIndexerTestDB(t)
	// Swap in the erroring wrapper. Same-package access to the unexported
	// `metadata` field is intentional and follows the pattern used by
	// other database/*_test.go files (e.g. batch_test.go) that
	// prod internal state directly.
	db.metadata = &erroringMetadata{
		MetadataStore: db.metadata,
		injectErr:     inner,
	}

	candidate := findBatchedCrossBlockSpendCandidate(t)
	// %s renders Blake2b256 exactly as the production sites will
	// (all three wraps use `tx.Hash()` as a `%s` arg).
	txHashStr := fmt.Sprintf("%s", candidate.producerTx.Hash())
	require.GreaterOrEqual(
		t,
		len(txHashStr),
		8,
		"Blake2b256 %%s output too short to be a valid hash: %q",
		txHashStr,
	)
	idx := candidate.producerIdx
	slot := candidate.producerPoint.Slot
	idxStr := fmt.Sprint(idx)
	slotStr := fmt.Sprint(slot)

	// --- Path 1: batch (batch.go: SetTransactionBatched) ---
	// The batched path stages the producer's UTxOs so that a real accumulator
	// can be built and the consumed-input step passes. Only the terminal
	// metadata.SetTransactionBatched call is forced to fail.
	_ = stagedProducer(t, db, candidate)
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	batchErr := db.SetTransactionBatched(
		context.Background(),
		candidate.producerTx,
		candidate.producerPoint,
		candidate.producerIdx,
		0,   // updateEpoch
		nil, // pparamUpdates
		nil, // certDeposits
		mustBlockOffsets(t, candidate.producerBlock),
		acc,
		txn, 0,
	)
	_ = txn.Rollback()
	txn.Release()
	assertProductionWrap(
		t,
		batchErr,
		inner,
		"batch idx",
		idxStr,
		slotStr,
		txHashStr,
	)

	// --- Path 2: block (transaction.go: SetTransaction) ---
	// Non-batched form uses the same setup, but the wrap-site prefix is
	// "block idx" instead of "batch idx".
	txn2 := db.Transaction(context.Background(), true)
	blockErr := db.SetTransaction(
		context.Background(),
		candidate.producerTx,
		candidate.producerPoint,
		candidate.producerIdx,
		0,   // updateEpoch
		nil, // pparamUpdates
		nil, // certDeposits
		mustBlockOffsets(t, candidate.producerBlock),
		txn2, 0,
	)
	_ = txn2.Rollback()
	txn2.Release()
	assertProductionWrap(
		t,
		blockErr,
		inner,
		"block idx",
		idxStr,
		slotStr,
		txHashStr,
	)

	// --- Path 3: metadata-only (transaction.go: SetTransactionMetadataOnly) ---
	// Simpler path — no offsets or consumed-input recovery — but must still
	// produce the "metadata only" phrasing plus tx hash / block idx / slot.
	txn3 := db.Transaction(context.Background(), true)
	metaErr := db.SetTransactionMetadataOnly(
		context.Background(),
		candidate.producerTx,
		candidate.producerPoint,
		candidate.producerIdx,
		nil, // certDeposits
		txn3, 0,
	)
	_ = txn3.Rollback()
	txn3.Release()
	require.Error(t, metaErr)
	assertProductionWrap(
		t,
		metaErr,
		inner,
		"block idx",
		idxStr,
		slotStr,
		txHashStr,
	)
	// The "only" wrap has a distinguishing marker in addition to the shared
	// tx/idx/slot fields — pin it too so the two block-idx sites can't
	// collapse into the same wording without failing this test.
	require.Contains(
		t,
		metaErr.Error(),
		"metadata only for tx",
		"metadata-only wrap must contain 'metadata only for tx' marker; got %q",
		metaErr.Error(),
	)
}

// assertProductionWrap validates a wrapped error from one of the three
// production wrap sites: (a) errors.Is unwrap chain preserved,
// (b) tx hash rendered via %s appears, (c) idx label ("batch idx" or
// "block idx") and its numeric value appear, (d) slot decimal appears,
// (e) inner error text preserved. It intentionally does NOT pin the
// entire format string so minor wording refinements (e.g. reordering)
// don't require churn — only field drift fails.
func assertProductionWrap(
	t *testing.T,
	wrapped, inner error,
	idxLabel, idxStr, slotStr, txHashStr string,
) {
	t.Helper()
	require.Error(
		t,
		wrapped,
		"expected non-nil error from production wrap site",
	)
	require.Truef(
		t,
		errors.Is(wrapped, inner),
		"wrap chain broken: errors.Is(wrapped, inner) == false; wrapped=%q",
		wrapped.Error(),
	)
	msg := wrapped.Error()
	require.Contains(
		t,
		msg,
		txHashStr,
		"wrap missing tx hash %q; got %q",
		txHashStr,
		msg,
	)
	require.Contains(
		t,
		msg,
		idxLabel,
		"wrap missing %q label; got %q",
		idxLabel,
		msg,
	)
	require.Contains(t, msg, idxLabel+" "+idxStr,
		"wrap missing %q with numeric value %q; got %q", idxLabel, idxStr, msg)
	require.Contains(t, msg, "slot "+slotStr,
		"wrap missing slot decimal %q; got %q", "slot "+slotStr, msg)
	require.Contains(t, msg, inner.Error(),
		"wrap dropped inner error text %q; got %q", inner.Error(), msg)
	// Also require the shared prefix to keep the two blocks-idx sites
	// grepable by operators; the exact phrase is the invariant.
	require.True(
		t,
		strings.Contains(msg, "set transaction metadata for tx ") ||
			strings.Contains(msg, "set transaction metadata only for tx "),
		"wrap missing 'set transaction metadata[ only] for tx ' prefix; got %q",
		msg,
	)
}

// collateralReturnAddress is an arbitrary mainnet payment address; the
// collateral-return fixtures only need a decodable one.
const collateralReturnAddress = "addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd"

// noOutputsTx is the legal zero-output transaction shape: a valid
// transaction that declares no outputs, so Produced() is empty too. On chain
// this is e.g. a stake registration that spends its whole input on the deposit
// plus the fee and returns no change.
type noOutputsTx struct {
	lcommon.Transaction
}

func (t noOutputsTx) Outputs() []lcommon.TransactionOutput { return nil }

func (t noOutputsTx) Produced() []lcommon.Utxo { return nil }

// droppedOutputsTx is the unexpected shape: a valid transaction that declares
// outputs but produces no UTxOs. Produced() maps one-to-one onto Outputs() for
// a valid transaction, so this cannot occur on chain -- it would mean outputs
// were dropped before storage.
type droppedOutputsTx struct {
	lcommon.Transaction
}

func (t droppedOutputsTx) Produced() []lcommon.Utxo { return nil }

// invalidTx is the phase-2 failure shape, where Produced() is the collateral
// return alone. A nil collateralReturn is the legal zero-output case; a
// non-nil one that still produces nothing has lost the collateral return.
type invalidTx struct {
	lcommon.Transaction
	collateralReturn lcommon.TransactionOutput
}

func (t invalidTx) IsValid() bool { return false }

func (t invalidTx) CollateralReturn() lcommon.TransactionOutput {
	return t.collateralReturn
}

func (t invalidTx) Produced() []lcommon.Utxo { return nil }

// collateralReturnTx is the shape a real phase-2 failure takes in Babbage and
// later: invalid, a non-nil collateral return, and a Produced() that carries
// that return at index len(Outputs()). It is the true negative for the
// collateral branch of the warning -- the only shape where a non-nil
// CollateralReturn() coexists with a correctly stored UTxO, so it is the shape
// that would expose the branch firing on declaration alone rather than on loss.
type collateralReturnTx struct {
	lcommon.Transaction
	collateralReturn lcommon.TransactionOutput
}

func (t collateralReturnTx) IsValid() bool { return false }

func (t collateralReturnTx) CollateralReturn() lcommon.TransactionOutput {
	return t.collateralReturn
}

func (t collateralReturnTx) Produced() []lcommon.Utxo {
	return []lcommon.Utxo{
		{
			Id: shelley.MustNewShelleyTransactionInput(
				t.Hash().String(),
				len(t.Outputs()),
			),
			Output: t.collateralReturn,
		},
	}
}

// TestSetTransactionZeroProducedOutputsLogging covers the log emitted when a
// transaction stores no UTxOs. A zero-output transaction is a legal shape and
// must not warn; only losing declared outputs is worth an operator's
// attention.
func TestSetTransactionZeroProducedOutputsLogging(t *testing.T) {
	t.Parallel()

	candidate := findGapConsumeCandidateWithoutCertificates(t)

	// newStagedDB stages the consumer's producers so the consumed inputs
	// resolve, leaving the produced-side logging as the only thing under test.
	newStagedDB := func(t *testing.T, logs *syncLogBuffer) *Database {
		t.Helper()
		db, err := newTestDatabase(t, &Config{
			Role:    RoleIndexer,
			DataDir: t.TempDir(),
			Logger: slog.New(slog.NewJSONHandler(
				logs,
				&slog.HandlerOptions{Level: slog.LevelDebug},
			)),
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
		return db
	}

	// Clear the staging logs so warnings from writing blocks and producer
	// transactions do not carry into the assertions. The live database can
	// still write maintenance logs while the test captures transaction logs.
	setTx := func(
		t *testing.T,
		db *Database,
		logs *syncLogBuffer,
		tx lcommon.Transaction,
		withOffsets ...func(*BlockIngestionResult),
	) string {
		t.Helper()
		offsets := mustBlockOffsets(t, candidate.consumerBlock)
		for _, fn := range withOffsets {
			fn(offsets)
		}
		logs.Reset()
		require.NoError(t, db.SetTransactionWithOpts(
			context.Background(),
			tx,
			candidate.consumerPoint,
			0,
			0,
			nil,
			nil,
			offsets,
			nil,
			BatchedTxIngestOpts{},
		))
		return logs.String()
	}

	t.Run("zero-output transaction does not warn", func(t *testing.T) {
		t.Parallel()
		var logs syncLogBuffer
		db := newStagedDB(t, &logs)
		out := setTx(
			t, db, &logs,
			noOutputsTx{Transaction: candidate.consumerTx},
		)
		require.NotContains(t, out, `"level":"WARN"`)
	})

	t.Run("transaction with outputs does not warn", func(t *testing.T) {
		t.Parallel()
		var logs syncLogBuffer
		db := newStagedDB(t, &logs)
		out := setTx(t, db, &logs, candidate.consumerTx)
		require.NotContains(t, out, `"level":"WARN"`)
	})

	t.Run("dropped outputs warn", func(t *testing.T) {
		t.Parallel()
		var logs syncLogBuffer
		db := newStagedDB(t, &logs)
		out := setTx(
			t, db, &logs,
			droppedOutputsTx{Transaction: candidate.consumerTx},
		)
		require.Contains(t, out, `"level":"WARN"`)
		require.Contains(
			t,
			out,
			"valid transaction produced no UTxOs despite declaring outputs",
		)
		// The count names what was dropped, so it must be the declared
		// outputs rather than the (empty) produced set.
		require.Contains(t, out, fmt.Sprintf(
			`"outputs":%d`,
			len(candidate.consumerTx.Outputs()),
		))
	})

	t.Run(
		"invalid transaction without collateral return does not warn",
		func(t *testing.T) {
			t.Parallel()
			var logs syncLogBuffer
			db := newStagedDB(t, &logs)
			out := setTx(
				t, db, &logs,
				invalidTx{Transaction: candidate.consumerTx},
			)
			require.NotContains(t, out, `"level":"WARN"`)
		},
	)

	t.Run("dropped collateral return warns", func(t *testing.T) {
		t.Parallel()
		const collateralLovelace = 1_000_000
		collateralReturn, err := mockledger.NewTransactionOutputBuilder().
			WithAddress(collateralReturnAddress).
			WithLovelace(collateralLovelace).
			Build()
		require.NoError(t, err)
		var logs syncLogBuffer
		db := newStagedDB(t, &logs)
		out := setTx(t, db, &logs, invalidTx{
			Transaction:      candidate.consumerTx,
			collateralReturn: collateralReturn,
		})
		require.Contains(t, out, `"level":"WARN"`)
		// The dropped declaration here is the collateral return, so the
		// message and the attribute must name it. Reporting the transaction's
		// outputs instead would point an operator at a field that is not what
		// went missing.
		require.Contains(
			t,
			out,
			"invalid transaction produced no UTxOs despite declaring "+
				"a collateral return",
		)
		require.Contains(t, out, fmt.Sprintf(
			`"collateralReturnLovelace":"%d"`,
			collateralLovelace,
		))
		require.NotContains(t, out, `"outputs":`)
		require.NotContains(t, out, "despite declaring outputs")
	})

	t.Run(
		"invalid transaction keeping its collateral return does not warn",
		func(t *testing.T) {
			t.Parallel()
			collateralReturn, err := mockledger.NewTransactionOutputBuilder().
				WithAddress(collateralReturnAddress).
				WithLovelace(1_000_000).
				Build()
			require.NoError(t, err)
			var logs syncLogBuffer
			db := newStagedDB(t, &logs)
			var txHash [32]byte
			copy(txHash[:], ledgerHashBytes(candidate.consumerTx.Hash()))
			collateralIdx := uint32(len(candidate.consumerTx.Outputs()))
			out := setTx(
				t, db, &logs,
				collateralReturnTx{
					Transaction:      candidate.consumerTx,
					collateralReturn: collateralReturn,
				},
				func(offsets *BlockIngestionResult) {
					// The indexer only emits offsets for the outputs the
					// transaction declares, so the collateral return's index
					// has none and SetTransactionWithOpts would fail before
					// reaching the log. Nothing on this path decodes the
					// offset, so output 0's span stands in for it.
					offsets.UtxoOffsets[UtxoRef{
						TxId:      txHash,
						OutputIdx: collateralIdx,
					}] = offsets.UtxoOffsets[UtxoRef{
						TxId:      txHash,
						OutputIdx: 0,
					}]
				},
			)
			require.NotContains(t, out, `"level":"WARN"`)
		},
	)
}

func TestPhase1PersistsIndexerLayoutAndRejectsChange(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:       dataDir,
		StorageMode:   "core",
		Network:       "preprod",
		IndexerLayout: "split",
	})
	require.NoError(t, err)
	gates, err := db.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, "split", gates["indexer_layout"])
	require.NoError(t, closeTestDatabase(db))

	_, err = newTestDatabase(t, &Config{
		DataDir:       dataDir,
		StorageMode:   "core",
		Network:       "preprod",
		IndexerLayout: "shared",
	})
	var settingsErr NodeSettingsError
	require.True(t, errors.As(err, &settingsErr))
	require.Contains(t, settingsErr.Error(), "indexer layout")

	// A caller that does not know the layout leaves the gate alone.
	db, err = newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "core",
		Network:     "preprod",
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))
}

func TestPhase1RefusesSplitOnExistingDatabase(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	db, err := newTestDatabase(t, &Config{
		DataDir:     dataDir,
		StorageMode: "api",
		Network:     "preprod",
	})
	require.NoError(t, err)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point:       ocommon.Point{Slot: 100, Hash: bytes.Repeat([]byte{1}, 32)},
		BlockNumber: 5,
	}, nil))
	require.NoError(t, closeTestDatabase(db))

	// The database predates the gate and holds blocks: split must be refused
	// rather than filled in.
	_, err = newTestDatabase(t, &Config{
		DataDir:       dataDir,
		StorageMode:   "api",
		Network:       "preprod",
		IndexerLayout: "split",
	})
	var settingsErr NodeSettingsError
	require.True(t, errors.As(err, &settingsErr), "got %v", err)
	require.Contains(t, settingsErr.Error(), "indexer layout")

	// Shared is still accepted on that database.
	db, err = newTestDatabase(t, &Config{
		DataDir:       dataDir,
		StorageMode:   "api",
		Network:       "preprod",
		IndexerLayout: "shared",
	})
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(db))
}
