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

package indexer

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	dingotestutil "github.com/blinklabs-io/dingo/internal/test/testutil"
	dingoLedger "github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	fxcbor "github.com/fxamacker/cbor/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

// testPolicyID is a 28-byte (56 hex-char) cNIGHT policy ID.
const testPolicyID = "0691b2fecca1ac4f53cb6dfb00b7013e561d1f34403b957cbb5af1fa"

// testAssetNameHex is "NIGHT" (hex: 4e49474854).
const testAssetNameHex = "4e49474854"

// testAuthAssetNameHex is "AUTH" (hex: 41555448).
const testAuthAssetNameHex = "41555448"

// testAuthPolicyID is the expected auth-token policy (28 bytes, all 0xCC).
const testAuthPolicyID = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

// testMappingAddr is used as the mapping validator address in tests.
const testMappingAddr = "addr_test1wplxjzranravtp574s2wz00md7vz9rzpucu252je68u9a8qzjheng"

// testOtherAddr is a distinct address used for non-relevant outputs.
const testOtherAddr = "addr_test1qpe6s9amgfwtu9u6lqj998vke6uncswr4dg88qqft5d7f67kfjf77qy57hqhnefcqyy7hmhsygj9j38rj984hn9r57fswc4wg0"

// testCouncilAddr is a second governance address (Technical Committee uses
// testMappingAddr; council uses this one so the two can be distinguished).
const testCouncilAddr = testOtherAddr

// testGovPolicyID is a 28-byte (56 hex-char) policy used for governance / Ariadne tests.
const testGovPolicyID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// testCouncilPolicyID is a distinct 28-byte policy used for Council governance tests.
const testCouncilPolicyID = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddd"

// testPermPolicyID is a 28-byte (56 hex-char) policy used for permissioned-candidate tests.
const testPermPolicyID = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

// pad32 returns a 64-char hex string by appending zero bytes after prefix.
// prefix must be a valid hex string of at most 64 chars.
func pad32(prefix string) string {
	need := 64 - len(prefix)
	return prefix + hex.EncodeToString(make([]byte, need/2))
}

type testStore struct {
	*dbtest.PayloadStore
	raw *sql.DB
}

// resolve returns the bytes a payload column's offset names.
func (s *testStore) resolve(t *testing.T, column []byte) []byte {
	t.Helper()
	if len(column) == 0 {
		return column
	}
	payload, err := s.Archive.ResolvePayload(column)
	require.NoError(t, err)
	return payload
}

// setupTestStore creates a file-backed SQLite store so tests can use the
// shared production implementation while retaining a raw SQL assertion
// fixture. Schema ownership remains entirely with the migration runner.
func setupTestStore(t *testing.T) *testStore {
	t.Helper()
	dataDir := t.TempDir()
	// Migrating the schema per test dominates the cost under -race; start from
	// the process-wide migrated template instead.
	template, err := dbtest.MetadataTemplateBytes()
	require.NoError(t, err)
	require.NoError(t, dbtest.SeedMetadataTemplateBytes(dataDir, template))
	store, err := sqlite.NewSQLStore(
		sqlite.Config{DataDir: dataDir},
		metadata.ProviderDependencies{
			Logger: slog.New(slog.NewTextHandler(os.Stderr, nil)),
		},
	)
	require.NoError(t, err)
	require.NoError(t, store.Start(context.Background()))
	raw, err := sql.Open(
		"sqlite",
		"file:"+filepath.Join(dataDir, "metadata.sqlite")+
			"?_pragma=busy_timeout(30000)&_pragma=foreign_keys(1)"+
			"&_pragma=synchronous(OFF)",
	)
	require.NoError(t, err)
	require.NoError(t, raw.Ping())
	t.Cleanup(func() {
		require.NoError(t, raw.Close())
		require.NoError(t, store.Close())
	})
	return &testStore{PayloadStore: dbtest.NewPayloadStore(store), raw: raw}
}

// setupIndexer creates a test Indexer backed by the given store.
// It uses testAuthPolicyID to enforce policy-scoped auth-token matching.
func setupIndexer(t *testing.T, store *testStore) *Indexer {
	t.Helper()
	idx, err := New(Config{
		Metadata: store,
		SlotTimer: timestampFunc(func(slot uint64) (time.Time, error) {
			return time.UnixMilli(int64(slot)), nil
		}),
		Logger:                  slog.New(slog.NewTextHandler(os.Stderr, nil)),
		CNightPolicyID:          testPolicyID,
		CNightAssetName:         testAssetNameHex,
		MappingValidatorAddress: testMappingAddr,
		AuthTokenPolicyID:       testAuthPolicyID,
		AuthTokenAssetName:      testAuthAssetNameHex,
	})
	require.NoError(t, err)
	return idx
}

func allAssetCreates(
	t *testing.T,
	store *testStore,
) []models.MidnightAssetCreate {
	t.Helper()
	ret, err := store.FindMidnightAssetCreatesFrom(0, 0, 0, nil)
	require.NoError(t, err)
	return ret
}

func allAssetSpends(
	t *testing.T,
	store *testStore,
) []models.MidnightAssetSpend {
	t.Helper()
	ret, err := store.FindMidnightAssetSpendsFrom(0, 0, 0, nil)
	require.NoError(t, err)
	return ret
}

func allRegistrations(
	t *testing.T,
	store *testStore,
) []models.MidnightRegistration {
	t.Helper()
	ret, err := store.FindMidnightRegistrationsFrom(0, 0, 0, nil)
	require.NoError(t, err)
	return ret
}

func allDeregistrations(
	t *testing.T,
	store *testStore,
) []models.MidnightDeregistration {
	t.Helper()
	ret, err := store.FindMidnightDeregistrationsFrom(0, 0, 0, nil)
	require.NoError(t, err)
	return ret
}

func governanceDatums(
	t *testing.T,
	store *testStore,
	datumType string,
) []models.MidnightGovernanceDatum {
	t.Helper()
	query := `
SELECT id, datum_type, tx_hash, output_index, datum, block_number
FROM midnight_governance_datums`
	args := []any{}
	if datumType != "" {
		query += " WHERE datum_type = ?"
		args = append(args, datumType)
	}
	query += " ORDER BY id"
	rows, err := store.raw.Query(query, args...)
	require.NoError(t, err)
	defer rows.Close()
	ret := []models.MidnightGovernanceDatum{}
	for rows.Next() {
		var item models.MidnightGovernanceDatum
		require.NoError(t, rows.Scan(
			&item.ID,
			&item.DatumType,
			&item.TxHash,
			&item.OutputIndex,
			&item.Datum,
			&item.BlockNumber,
		))
		item.Datum = store.resolve(t, item.Datum)
		ret = append(ret, item)
	}
	require.NoError(t, rows.Err())
	return ret
}

func ariadneParams(
	t *testing.T,
	store *testStore,
) []models.MidnightAriadneParams {
	t.Helper()
	rows, err := store.raw.Query(`
SELECT id, epoch, datum
FROM midnight_ariadne_params
ORDER BY epoch`)
	require.NoError(t, err)
	defer rows.Close()
	ret := []models.MidnightAriadneParams{}
	for rows.Next() {
		var item models.MidnightAriadneParams
		require.NoError(t, rows.Scan(&item.ID, &item.Epoch, &item.Datum))
		item.Datum = store.resolve(t, item.Datum)
		ret = append(ret, item)
	}
	require.NoError(t, rows.Err())
	return ret
}

func epochCandidateSnapshots(
	t *testing.T,
	store *testStore,
) []models.MidnightEpochCandidates {
	t.Helper()
	rows, err := store.raw.Query(`
SELECT id, epoch, block_number, candidates_cbor
FROM midnight_epoch_candidates
ORDER BY epoch`)
	require.NoError(t, err)
	defer rows.Close()
	ret := []models.MidnightEpochCandidates{}
	for rows.Next() {
		var item models.MidnightEpochCandidates
		require.NoError(t, rows.Scan(
			&item.ID,
			&item.Epoch,
			&item.BlockNumber,
			&item.CandidatesCbor,
		))
		ret = append(ret, item)
	}
	require.NoError(t, rows.Err())
	return ret
}

func committeeCandidateRegistrations(
	t *testing.T,
	store *testStore,
) []models.MidnightCommitteeCandidateRegistration {
	t.Helper()
	rows, err := store.raw.Query(`
SELECT id, tx_hash, output_index, block_number, slot_number, tx_index,
       tx_inputs_cbor
FROM midnight_committee_candidate_registrations
ORDER BY id`)
	require.NoError(t, err)
	defer rows.Close()
	ret := []models.MidnightCommitteeCandidateRegistration{}
	for rows.Next() {
		var item models.MidnightCommitteeCandidateRegistration
		require.NoError(t, rows.Scan(
			&item.ID,
			&item.TxHash,
			&item.OutputIndex,
			&item.BlockNumber,
			&item.SlotNumber,
			&item.TxIndex,
			&item.TxInputsCbor,
		))
		ret = append(ret, item)
	}
	require.NoError(t, rows.Err())
	return ret
}

// testBlock creates a minimal models.Block for use in tests.
func testBlock(number uint64, slot uint64, hashByte byte) models.Block {
	hash := make([]byte, 32)
	hash[0] = hashByte
	return models.Block{
		Number: number,
		Slot:   slot,
		Hash:   hash,
	}
}

// buildCNightOutput builds a mock output containing a cNIGHT token.
func buildCNightOutput(
	t *testing.T,
	policyHex, assetNameHex string,
	amount uint64,
) lcommon.TransactionOutput {
	t.Helper()
	policyBytes, err := hex.DecodeString(policyHex)
	require.NoError(t, err)
	assetName, err := hex.DecodeString(assetNameHex)
	require.NoError(t, err)
	out, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(testOtherAddr).
		WithLovelace(2_000_000).
		WithAssets(mockledger.Asset{
			PolicyId:  policyBytes,
			AssetName: assetName,
			Amount:    amount,
		}).
		Build()
	require.NoError(t, err)
	return out
}

// buildAuthOutput builds a mock output at the mapping validator address
// with an inline datum and auth token.
func buildAuthOutput(
	t *testing.T,
	policyHex, authAssetNameHex string,
	datumCbor []byte,
) lcommon.TransactionOutput {
	t.Helper()
	policyBytes, err := hex.DecodeString(policyHex)
	require.NoError(t, err)
	assetName, err := hex.DecodeString(authAssetNameHex)
	require.NoError(t, err)
	out, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(testMappingAddr).
		WithLovelace(2_000_000).
		WithAssets(mockledger.Asset{
			PolicyId:  policyBytes,
			AssetName: assetName,
			Amount:    1,
		}).
		WithDatum(datumCbor).
		Build()
	require.NoError(t, err)
	return out
}

// buildInput builds a mock transaction input from a hex tx hash.
func buildInput(
	t *testing.T,
	txHashHex string,
	index uint32,
) lcommon.TransactionInput {
	t.Helper()
	txBytes, err := hex.DecodeString(txHashHex)
	require.NoError(t, err)
	inp, err := mockledger.NewSimpleTransactionInput(txBytes, index)
	require.NoError(t, err)
	return inp
}

// buildTx assembles a mock transaction with the given ID, inputs, and outputs.
func buildTx(
	t *testing.T,
	txHashHex string,
	inputs []lcommon.TransactionInput,
	outputs []lcommon.TransactionOutput,
) lcommon.Transaction {
	t.Helper()
	txBytes, err := hex.DecodeString(txHashHex)
	require.NoError(t, err)
	builder := mockledger.NewTransactionBuilder().
		WithId(txBytes).
		WithFee(200_000)
	for _, inp := range inputs {
		builder = builder.WithInputs(inp)
	}
	for _, out := range outputs {
		builder = builder.WithOutputs(out)
	}
	tx, err := builder.Build()
	require.NoError(t, err)
	return tx
}

// simpleDatumCbor returns a minimal valid CBOR encoding (integer 1) that
// can be used as an inline datum.
func simpleDatumCbor(t *testing.T) []byte {
	t.Helper()
	encoded, err := cbor.Encode(uint64(1))
	require.NoError(t, err)
	return encoded
}

// anyOutput is a helper that builds a plain lovelace-only output.
func anyOutput(t *testing.T) lcommon.TransactionOutput {
	t.Helper()
	out, err := mockledger.NewSimpleTransactionOutput(testOtherAddr, 1_500_000)
	require.NoError(t, err)
	return out
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

// TestCNightCreate_HappyPath verifies that a transaction output containing a
// cNIGHT token is written to midnight_asset_creates and tracked in memory.
func TestCNightCreate_HappyPath(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	txHash := pad32("aabbccdd")
	cnightOut := buildCNightOutput(t, testPolicyID, testAssetNameHex, 500)
	dummyIn := buildInput(t, pad32("1122334455667788"), 0)
	tx := buildTx(
		t,
		txHash,
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{cnightOut},
	)

	block := testBlock(1, 100, 0xAA)
	require.NoError(
		t,
		idx.processBlock(block, []lcommon.Transaction{tx}, 1_000_000),
	)

	creates := allAssetCreates(t, store)
	require.Len(t, creates, 1)
	assert.Equal(t, uint64(500), creates[0].Quantity)
	assert.Equal(t, uint64(1), creates[0].BlockNumber)
	assert.Equal(t, uint32(0), creates[0].OutputIndex)

	idx.mu.RLock()
	_, ok := idx.cNightUTxOs[utxoKey{TxHash: txHash, Index: 0}]
	idx.mu.RUnlock()
	assert.True(t, ok, "cNIGHT UTxO must be tracked in-memory after create")
}

func TestCNightIndexWaitsForLedgerCommit(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)
	// Wake the indexer with a ledger tip event, independently of the timer.
	idx.config.retryInterval = time.Hour
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	idx.config.EventBus = bus
	t.Cleanup(func() { require.NoError(t, idx.Stop(context.Background())) })
	rejected := testBlock(1, 100, 0xaa)
	replacement := testBlock(1, 100, 0xbb)
	var committedHash []byte
	idx.config.ResolveCommittedBlock = func(block models.Block) (*models.Block, error) {
		if !bytes.Equal(block.Hash, committedHash) {
			return nil, nil
		}
		return &block, nil
	}
	makeTx := func(block models.Block) lcommon.Transaction {
		return buildTx(
			t,
			hex.EncodeToString(block.Hash),
			[]lcommon.TransactionInput{buildInput(t, pad32("c0"), 0)},
			[]lcommon.TransactionOutput{
				buildCNightOutput(t, testPolicyID, testAssetNameHex, 500),
			},
		)
	}
	txs := map[byte]lcommon.Transaction{
		rejected.Hash[0]:    makeTx(rejected),
		replacement.Hash[0]: makeTx(replacement),
	}
	idx.config.BlockTransactions = func(
		_ context.Context,
		block models.Block,
	) ([]lcommon.Transaction, error) {
		return []lcommon.Transaction{txs[block.Hash[0]]}, nil
	}
	idx.Subscribe()
	send := func(action dingoLedger.BlockAction, block models.Block) {
		idx.handleBlockEvent(event.Event{Data: dingoLedger.BlockEvent{
			Action: action, Block: block,
		}})
	}

	send(dingoLedger.BlockActionApply, rejected)
	require.Empty(t, allAssetCreates(t, store))
	send(dingoLedger.BlockActionUndo, rejected)
	send(dingoLedger.BlockActionApply, replacement)
	require.Empty(t, allAssetCreates(t, store))

	committedHash = replacement.Hash
	require.NoError(t, bus.PublishBlocking(
		dingoLedger.TipEventType,
		event.NewEvent(dingoLedger.TipEventType, dingoLedger.TipEvent{}),
	))
	dingotestutil.WaitForCondition(t, func() bool {
		return len(allAssetCreates(t, store)) > 0
	}, 5*time.Second, "the committed block did not reach the asset index")
	creates := allAssetCreates(t, store)
	require.Len(t, creates, 1)
	require.Equal(t, replacement.Hash, creates[0].TxHash)
}

func TestCNightUndoRemovesRowsFromBeforeCommitGating(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	legacy := setupIndexer(t, store)
	block := testBlock(1, 100, 0xaa)
	tx := buildTx(
		t, pad32("aa"),
		[]lcommon.TransactionInput{buildInput(t, pad32("c0"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 500),
		},
	)
	require.NoError(t, legacy.processBlock(block, []lcommon.Transaction{tx}, 100))
	require.NoError(t, legacy.updateCheckpoint(block.Slot))

	cfg := legacy.config
	cfg.EventBus = event.NewEventBus(nil, nil)
	t.Cleanup(cfg.EventBus.Close)
	cfg.retryInterval = time.Hour
	cfg.BlockIterator = func(uint64, uint64, func(models.Block) error) error {
		return nil
	}
	cfg.ResolveCommittedBlock = func(models.Block) (*models.Block, error) {
		return nil, nil
	}
	cfg.BlockTransactions = func(context.Context, models.Block) ([]lcommon.Transaction, error) {
		return []lcommon.Transaction{tx}, nil
	}
	idx, err := New(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, idx.Stop(context.Background())) })
	for _, action := range []dingoLedger.BlockAction{
		dingoLedger.BlockActionApply, dingoLedger.BlockActionUndo,
	} {
		idx.handleBlockEvent(event.Event{Data: dingoLedger.BlockEvent{
			Action: action, Block: block,
		}})
	}
	require.Empty(t, allAssetCreates(t, store))
}

// TestCheckedCnightQuantity_Boundary verifies checkedCnightQuantity accepts
// every value up to math.MaxInt64 (the shared mock's Asset.Amount field is
// itself a uint64, so this is exercised directly rather than through
// processBlock/buildCNightOutput), and rejects both a big.Int amount that
// would silently truncate via big.Int.Uint64 and a legitimate uint64 value
// above math.MaxInt64 -- the latter fits in a uint64 but would still fail
// to persist, since midnight_asset_creates.quantity is a signed SQLite
// INTEGER column.
func TestCheckedCnightQuantity_Boundary(t *testing.T) {
	t.Parallel()

	got, err := checkedCnightQuantity(big.NewInt(math.MaxInt64))
	require.NoError(t, err)
	assert.Equal(t, uint64(math.MaxInt64), got)

	_, err = checkedCnightQuantity(new(big.Int).SetUint64(math.MaxUint64))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "signed 64-bit storage range")

	overflow := new(big.Int).Add(
		new(big.Int).SetUint64(math.MaxUint64),
		big.NewInt(1),
	)
	_, err = checkedCnightQuantity(overflow)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not fit in uint64")
}

// TestCNightCreate_OutOfDomainQuantityDoesNotAbortBlock verifies that an
// otherwise valid block continues past a cNIGHT output whose quantity cannot
// be represented by the signed database column. The backfill entry point is
// used so the production processBlock path and its checkpoint update are both
// covered: the invalid output is skipped, the valid companion is persisted and
// tracked, and the block still advances the checkpoint.
func TestCNightCreate_OutOfDomainQuantityDoesNotAbortBlock(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	invalidHash := pad32("e1000001")
	validHash := pad32("e1000002")
	plainHash := pad32("e1000003")
	txs := []lcommon.Transaction{
		buildTx(t, invalidHash,
			[]lcommon.TransactionInput{buildInput(t, pad32("e1000000"), 0)},
			[]lcommon.TransactionOutput{
				buildCNightOutput(t, testPolicyID, testAssetNameHex, math.MaxInt64+1),
			}),
		buildTx(t, validHash,
			[]lcommon.TransactionInput{buildInput(t, pad32("e1000010"), 0)},
			[]lcommon.TransactionOutput{
				buildCNightOutput(t, testPolicyID, testAssetNameHex, 42),
			}),
		buildTx(t, plainHash,
			[]lcommon.TransactionInput{buildInput(t, pad32("e1000020"), 0)},
			[]lcommon.TransactionOutput{anyOutput(t)}),
	}
	block := testBlock(7, 700, 0xE7)
	idx.config.BlockIterator = func(startSlot, endSlot uint64, fn func(models.Block) error) error {
		return fn(block)
	}
	idx.config.blockDecoder = func(got models.Block) ([]lcommon.Transaction, error) {
		require.Equal(t, block.Number, got.Number)
		return txs, nil
	}

	require.NoError(t, idx.Backfill())

	creates := allAssetCreates(t, store)
	require.Len(t, creates, 1, "only the representable cNIGHT output must be indexed")
	assert.Equal(t, uint64(42), creates[0].Quantity)
	assert.Equal(t, validHashBytes(t, validHash), creates[0].TxHash)

	idx.mu.RLock()
	_, invalidTracked := idx.cNightUTxOs[utxoKey{TxHash: invalidHash, Index: 0}]
	_, validTracked := idx.cNightUTxOs[utxoKey{TxHash: validHash, Index: 0}]
	idx.mu.RUnlock()
	assert.False(t, invalidTracked, "out-of-domain cNIGHT UTxO must not be tracked")
	assert.True(t, validTracked, "valid companion cNIGHT UTxO must remain tracked")

	cp, err := store.GetBackfillCheckpoint(midnightCheckpointPhase, nil)
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, block.Slot, cp.LastSlot, "successful block processing must advance checkpoint")
}

func validHashBytes(t *testing.T, hash string) []byte {
	t.Helper()
	ret, err := hex.DecodeString(hash)
	require.NoError(t, err)
	return ret
}

// TestCNightSpend_HappyPath verifies that spending a tracked cNIGHT UTxO
// writes a midnight_asset_spend row and removes it from the in-memory set.
func TestCNightSpend_HappyPath(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	// Block 1: create the cNIGHT UTxO.
	createTxHash := pad32("cccc0000")
	cnightOut := buildCNightOutput(t, testPolicyID, testAssetNameHex, 250)
	dummyIn := buildInput(t, pad32("dddd0000"), 0)
	createTx := buildTx(
		t,
		createTxHash,
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{cnightOut},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0x01),
			[]lcommon.Transaction{createTx},
			1_000,
		),
	)

	// Block 2: spend the cNIGHT UTxO.
	spendTxHash := pad32("eeee0000")
	spendIn := buildInput(t, createTxHash, 0)
	spendTx := buildTx(
		t,
		spendTxHash,
		[]lcommon.TransactionInput{spendIn},
		[]lcommon.TransactionOutput{anyOutput(t)},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(2, 200, 0x02),
			[]lcommon.Transaction{spendTx},
			2_000,
		),
	)

	spends := allAssetSpends(t, store)
	require.Len(t, spends, 1)
	assert.Equal(t, uint64(250), spends[0].Quantity)
	assert.Equal(t, uint64(2), spends[0].BlockNumber)

	idx.mu.RLock()
	_, ok := idx.cNightUTxOs[utxoKey{TxHash: createTxHash, Index: 0}]
	idx.mu.RUnlock()
	assert.False(t, ok, "spent cNIGHT UTxO must be removed from in-memory set")
}

// TestRegistration_HappyPath verifies that a transaction output at the mapping
// validator address with the correct auth policy+name and inline datum is
// written to midnight_registrations.
func TestRegistration_HappyPath(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	datumCbor := simpleDatumCbor(t)
	// Use the expected auth policy (testAuthPolicyID).
	regOut := buildAuthOutput(
		t,
		testAuthPolicyID,
		testAuthAssetNameHex,
		datumCbor,
	)
	dummyIn := buildInput(t, pad32("aaaa1111"), 0)
	regTxHash := pad32("bbbb1111")
	regTx := buildTx(
		t,
		regTxHash,
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{regOut},
	)

	require.NoError(
		t,
		idx.processBlock(
			testBlock(5, 500, 0x05),
			[]lcommon.Transaction{regTx},
			5_000,
		),
	)

	regs := allRegistrations(t, store)
	require.Len(t, regs, 1)
	assert.Equal(t, uint64(5), regs[0].BlockNumber)
	assert.NotEmpty(t, regs[0].FullDatum)

	idx.mu.RLock()
	_, ok := idx.regUTxOs[utxoKey{TxHash: regTxHash, Index: 0}]
	idx.mu.RUnlock()
	assert.True(t, ok, "registration UTxO must be tracked in-memory")
}

// TestRegistration_WrongPolicy verifies that a spoofed auth token under a
// different policy is NOT indexed when AuthTokenPolicyID is configured.
func TestRegistration_WrongPolicy(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	// Mint the auth asset name under a different (wrong) policy.
	wrongPolicy := "aaaabbbbccccddddeeeeffffaaaabbbbccccddddeeeeffffaaaabbbb"
	datumCbor := simpleDatumCbor(t)
	spoofedOut := buildAuthOutput(
		t,
		wrongPolicy,
		testAuthAssetNameHex,
		datumCbor,
	)
	dummyIn := buildInput(t, pad32("aa000001"), 0)
	spoofedTx := buildTx(t, pad32("bb000001"),
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{spoofedOut})

	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0x01),
			[]lcommon.Transaction{spoofedTx},
			1_000,
		),
	)

	regs := allRegistrations(t, store)
	assert.Empty(
		t,
		regs,
		"spoofed auth token under wrong policy must not be indexed",
	)
}

// TestDeregistration_HappyPath verifies that spending a tracked registration
// UTxO writes a midnight_deregistrations row and clears the in-memory entry.
func TestDeregistration_HappyPath(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	authPolicy := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	datumCbor := simpleDatumCbor(t)

	// Block 1: register.
	regTxHash := pad32("ee000001")
	regOut := buildAuthOutput(t, authPolicy, testAuthAssetNameHex, datumCbor)
	dummyIn := buildInput(t, pad32("ff000001"), 0)
	regTx := buildTx(
		t,
		regTxHash,
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{regOut},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0x10),
			[]lcommon.Transaction{regTx},
			1_000,
		),
	)

	// Block 2: deregister (spend the registration UTxO).
	deregTxHash := pad32("ee000002")
	deregIn := buildInput(t, regTxHash, 0)
	deregTx := buildTx(
		t,
		deregTxHash,
		[]lcommon.TransactionInput{deregIn},
		[]lcommon.TransactionOutput{anyOutput(t)},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(2, 200, 0x20),
			[]lcommon.Transaction{deregTx},
			2_000,
		),
	)

	deregs := allDeregistrations(t, store)
	require.Len(t, deregs, 1)
	assert.Equal(t, uint64(2), deregs[0].BlockNumber)
	assert.NotEmpty(t, deregs[0].FullDatum)

	idx.mu.RLock()
	_, ok := idx.regUTxOs[utxoKey{TxHash: regTxHash, Index: 0}]
	idx.mu.RUnlock()
	assert.False(t, ok, "deregistered UTxO must be removed from in-memory set")
}

// TestMixedBlock_RelevantAndNonRelevant verifies that only Midnight-relevant
// outputs are indexed when a block contains a mix of relevant and irrelevant
// transactions.
func TestMixedBlock_RelevantAndNonRelevant(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	// Non-relevant tx 1: plain ADA transfer.
	plainTx := buildTx(t, pad32("ef000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("ef000000"), 0)},
		[]lcommon.TransactionOutput{anyOutput(t)})

	// Non-relevant tx 2: asset from a different policy.
	wrongPolicyID := "ffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	wrongPolicyBytes, err := hex.DecodeString(wrongPolicyID)
	require.NoError(t, err)
	assetName, err := hex.DecodeString(testAssetNameHex)
	require.NoError(t, err)
	wrongOut, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(testOtherAddr).
		WithLovelace(1_000_000).
		WithAssets(mockledger.Asset{
			PolicyId:  wrongPolicyBytes,
			AssetName: assetName,
			Amount:    100,
		}).
		Build()
	require.NoError(t, err)
	wrongTx := buildTx(t, pad32("ff000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("ff000000"), 0)},
		[]lcommon.TransactionOutput{wrongOut})

	// Relevant tx: real cNIGHT output.
	cnightTxHash := pad32("c1900001")
	cnightTx := buildTx(
		t,
		cnightTxHash,
		[]lcommon.TransactionInput{buildInput(t, pad32("c1900000"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 77),
		},
	)

	block := testBlock(10, 1000, 0xFF)
	require.NoError(
		t,
		idx.processBlock(
			block,
			[]lcommon.Transaction{plainTx, wrongTx, cnightTx},
			10_000,
		),
	)

	creates := allAssetCreates(t, store)
	require.Len(t, creates, 1, "only the real cNIGHT output must be indexed")
	assert.Equal(t, uint64(77), creates[0].Quantity)

	spends := allAssetSpends(t, store)
	assert.Empty(t, spends)

	regs := allRegistrations(t, store)
	assert.Empty(t, regs)
}

// TestCNightCreate_Rollback verifies that rolling back a block deletes its
// cNIGHT create rows and removes the UTxO from the in-memory tracked set.
func TestCNightCreate_Rollback(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	txHash := pad32("dd000001")
	cnightOut := buildCNightOutput(t, testPolicyID, testAssetNameHex, 300)
	dummyIn := buildInput(t, pad32("dd000000"), 0)
	tx := buildTx(
		t,
		txHash,
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{cnightOut},
	)
	block1 := testBlock(7, 700, 0x07)
	require.NoError(
		t,
		idx.processBlock(block1, []lcommon.Transaction{tx}, 7_000),
	)

	creates := allAssetCreates(t, store)
	require.Len(t, creates, 1)

	idx.mu.RLock()
	_, inMem := idx.cNightUTxOs[utxoKey{TxHash: txHash, Index: 0}]
	idx.mu.RUnlock()
	require.True(t, inMem)

	idx.rollbackBlock(block1)

	creates = allAssetCreates(t, store)
	assert.Empty(t, creates, "create row must be deleted on rollback")

	idx.mu.RLock()
	_, inMem = idx.cNightUTxOs[utxoKey{TxHash: txHash, Index: 0}]
	idx.mu.RUnlock()
	assert.False(t, inMem, "UTxO must be removed from memory on rollback")
}

// TestCNightSpend_Rollback verifies that rolling back a block containing a
// cNIGHT spend deletes the spend row and restores the UTxO to memory.
func TestCNightSpend_Rollback(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	// Block 1: create.
	createTxHash := pad32("ee100001")
	cnightOut := buildCNightOutput(t, testPolicyID, testAssetNameHex, 150)
	block1 := testBlock(1, 100, 0x01)
	require.NoError(t, idx.processBlock(block1,
		[]lcommon.Transaction{buildTx(t, createTxHash,
			[]lcommon.TransactionInput{buildInput(t, pad32("ee100000"), 0)},
			[]lcommon.TransactionOutput{cnightOut})},
		1_000))

	// Block 2: spend.
	spendTxHash := pad32("ee200001")
	block2 := testBlock(2, 200, 0x02)
	require.NoError(t, idx.processBlock(block2,
		[]lcommon.Transaction{buildTx(t, spendTxHash,
			[]lcommon.TransactionInput{buildInput(t, createTxHash, 0)},
			[]lcommon.TransactionOutput{anyOutput(t)})},
		2_000))

	spends := allAssetSpends(t, store)
	require.Len(t, spends, 1)

	// Rollback block 2.
	idx.rollbackBlock(block2)

	spends = allAssetSpends(t, store)
	assert.Empty(t, spends, "spend row must be deleted on rollback")

	idx.mu.RLock()
	utxo, restored := idx.cNightUTxOs[utxoKey{TxHash: createTxHash, Index: 0}]
	idx.mu.RUnlock()
	assert.True(
		t,
		restored,
		"UTxO must be restored to memory after spend rollback",
	)
	assert.Equal(t, uint64(150), utxo.Quantity)
}

// TestRegistration_Rollback verifies that rolling back a block deletes its
// registration rows and removes the UTxO from the in-memory tracked set.
func TestRegistration_Rollback(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	datumCbor := simpleDatumCbor(t)
	regTxHash := pad32("ff100001")
	regOut := buildAuthOutput(
		t,
		testAuthPolicyID,
		testAuthAssetNameHex,
		datumCbor,
	)
	block1 := testBlock(3, 300, 0x03)
	require.NoError(t, idx.processBlock(block1,
		[]lcommon.Transaction{buildTx(t, regTxHash,
			[]lcommon.TransactionInput{buildInput(t, pad32("ff100000"), 0)},
			[]lcommon.TransactionOutput{regOut})},
		3_000))

	regs := allRegistrations(t, store)
	require.Len(t, regs, 1)

	idx.rollbackBlock(block1)

	regs = allRegistrations(t, store)
	assert.Empty(t, regs, "registration row must be deleted on rollback")

	idx.mu.RLock()
	_, inMem := idx.regUTxOs[utxoKey{TxHash: regTxHash, Index: 0}]
	idx.mu.RUnlock()
	assert.False(
		t,
		inMem,
		"registration UTxO must be removed from memory on rollback",
	)
}

// TestDeregistration_Rollback verifies that rolling back a block containing
// a deregistration deletes the dereg row and restores the reg UTxO to memory.
func TestDeregistration_Rollback(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	datumCbor := simpleDatumCbor(t)

	// Block 1: register.
	regTxHash := pad32("cc100001")
	block1 := testBlock(1, 100, 0x01)
	require.NoError(t, idx.processBlock(block1,
		[]lcommon.Transaction{buildTx(
			t,
			regTxHash,
			[]lcommon.TransactionInput{buildInput(t, pad32("cc100000"), 0)},
			[]lcommon.TransactionOutput{
				buildAuthOutput(
					t,
					testAuthPolicyID,
					testAuthAssetNameHex,
					datumCbor,
				),
			},
		)},
		1_000))

	// Block 2: deregister.
	deregTxHash := pad32("cc200001")
	block2 := testBlock(2, 200, 0x02)
	require.NoError(t, idx.processBlock(block2,
		[]lcommon.Transaction{buildTx(t, deregTxHash,
			[]lcommon.TransactionInput{buildInput(t, regTxHash, 0)},
			[]lcommon.TransactionOutput{anyOutput(t)})},
		2_000))

	deregs := allDeregistrations(t, store)
	require.Len(t, deregs, 1)

	// Rollback block 2.
	idx.rollbackBlock(block2)

	deregs = allDeregistrations(t, store)
	assert.Empty(t, deregs, "deregistration row must be deleted on rollback")

	idx.mu.RLock()
	reg, restored := idx.regUTxOs[utxoKey{TxHash: regTxHash, Index: 0}]
	idx.mu.RUnlock()
	assert.True(
		t,
		restored,
		"registration UTxO must be restored to memory after dereg rollback",
	)
	assert.Equal(
		t, datumCbor, reg.FullDatum,
		"the restored registration holds the datum, not its stored offset",
	)
	assert.NotEmpty(t, reg.FullDatumOffset)
	assert.NotEqual(t, datumCbor, reg.FullDatumOffset)

	// Re-applying the block must still be able to write the deregistration.
	require.NoError(t, idx.processBlock(block2,
		[]lcommon.Transaction{buildTx(t, deregTxHash,
			[]lcommon.TransactionInput{buildInput(t, regTxHash, 0)},
			[]lcommon.TransactionOutput{anyOutput(t)})},
		2_000))
	require.Len(t, allDeregistrations(t, store), 1)
}

// TestRollback_NoRecordedEvents verifies that rolling back a block that
// recorded no Midnight-relevant rows is a clean no-op: it returns without
// error, leaves the in-memory tracked sets unchanged, and does not touch rows
// belonging to other blocks. Deleting by a block number that matched nothing
// must not disturb earlier, non-rolled-back state.
func TestRollback_NoRecordedEvents(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupIndexer(t, store)

	// Block 1: a real cNIGHT create that must survive the rollback below.
	keepTxHash := pad32("a1000001")
	block1 := testBlock(1, 100, 0x01)
	require.NoError(t, idx.processBlock(block1,
		[]lcommon.Transaction{buildTx(
			t,
			keepTxHash,
			[]lcommon.TransactionInput{buildInput(t, pad32("a1000000"), 0)},
			[]lcommon.TransactionOutput{
				buildCNightOutput(t, testPolicyID, testAssetNameHex, 500),
			},
		)},
		1_000))

	// Block 2: only a non-relevant plain transfer, so nothing is recorded.
	plainTx := buildTx(t, pad32("b2000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("b2000000"), 0)},
		[]lcommon.TransactionOutput{anyOutput(t)})
	block2 := testBlock(2, 200, 0x02)
	require.NoError(
		t,
		idx.processBlock(block2, []lcommon.Transaction{plainTx}, 2_000),
	)

	// Precondition: block 2 wrote no rows; only block 1's create exists.
	creates := allAssetCreates(t, store)
	require.Len(t, creates, 1, "only block 1 should have recorded a create")

	idx.mu.RLock()
	utxoCountBefore := len(idx.cNightUTxOs)
	idx.mu.RUnlock()

	// Roll back block 2, which recorded no events. Must be a clean no-op.
	idx.rollbackBlock(block2)

	// Block 1's create row must be untouched by the rollback of an empty block.
	creates = allAssetCreates(t, store)
	assert.Len(
		t,
		creates,
		1,
		"rolling back a block with no recorded events must not delete other blocks' rows",
	)

	idx.mu.RLock()
	_, kept := idx.cNightUTxOs[utxoKey{TxHash: keepTxHash, Index: 0}]
	utxoCountAfter := len(idx.cNightUTxOs)
	idx.mu.RUnlock()
	assert.True(
		t,
		kept,
		"block 1's tracked UTxO must remain after rolling back an unrelated empty block",
	)
	assert.Equal(t, utxoCountBefore, utxoCountAfter,
		"tracked UTxO set must be unchanged by a no-op rollback")
}

// TestNew_PolicyIDLengthValidation verifies that New rejects policy IDs that
// are not exactly 28 bytes (56 hex characters).
func TestNew_PolicyIDLengthValidation(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	// Short cNIGHT policy (27 bytes = 54 hex chars).
	_, err := New(Config{
		Metadata:        store,
		Logger:          logger,
		CNightPolicyID:  "0691b2fecca1ac4f53cb6dfb00b7013e561d1f34403b957cbb5af1",
		CNightAssetName: testAssetNameHex,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cnight_policy_id")

	// Short auth token policy (27 bytes).
	_, err = New(Config{
		Metadata:           store,
		Logger:             logger,
		AuthTokenPolicyID:  "cccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		AuthTokenAssetName: testAuthAssetNameHex,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "auth_token_policy_id")
}

// TestNew_AuthTokenRequiresPolicyAndAssetName verifies that the auth token is
// identified by policy ID and asset name together. An asset name alone would
// match that name under any minting policy.
func TestNew_AuthTokenRequiresPolicyAndAssetName(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	_, err := New(Config{
		Metadata:           store,
		Logger:             logger,
		AuthTokenAssetName: testAuthAssetNameHex,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be set together")

	_, err = New(Config{
		Metadata:          store,
		Logger:            logger,
		AuthTokenPolicyID: testAuthPolicyID,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be set together")
}

// TestLoadTrackedUTxOs_RestoredOnStartup verifies that the indexer restores
// the in-memory tracked UTxO sets from the database on startup so that a
// spend arriving after restart is matched correctly.
func TestLoadTrackedUTxOs_RestoredOnStartup(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)

	// Simulate a cNIGHT create written in a previous run.
	txHashBytes, err := hex.DecodeString(pad32("abcd0001"))
	require.NoError(t, err)
	require.NoError(
		t,
		store.CreateMidnightAssetCreate(nil, &models.MidnightAssetCreate{
			Address:     []byte{0x01},
			Quantity:    100,
			TxHash:      txHashBytes,
			OutputIndex: 0,
			BlockNumber: 1,
			BlockHash:   make([]byte, 32),
			TxIndex:     0,
		}),
	)

	// A fresh indexer must load the create from DB.
	idx, err := New(Config{
		Metadata:                store,
		Logger:                  slog.New(slog.NewTextHandler(os.Stderr, nil)),
		CNightPolicyID:          testPolicyID,
		CNightAssetName:         testAssetNameHex,
		MappingValidatorAddress: testMappingAddr,
		AuthTokenPolicyID:       testAuthPolicyID,
		AuthTokenAssetName:      testAuthAssetNameHex,
	})
	require.NoError(t, err)

	txHashHex := hex.EncodeToString(txHashBytes)
	idx.mu.RLock()
	_, ok := idx.cNightUTxOs[utxoKey{TxHash: txHashHex, Index: 0}]
	idx.mu.RUnlock()
	assert.True(
		t,
		ok,
		"create loaded from DB must appear in the in-memory tracked set",
	)

	// Spend it and confirm the spend row is written.
	spendIn := buildInput(t, txHashHex, 0)
	spendTx := buildTx(t, pad32("5e0d0001"),
		[]lcommon.TransactionInput{spendIn},
		[]lcommon.TransactionOutput{anyOutput(t)})
	require.NoError(
		t,
		idx.processBlock(
			testBlock(2, 200, 0xBB),
			[]lcommon.Transaction{spendTx},
			2_000,
		),
	)

	spends := allAssetSpends(t, store)
	require.Len(t, spends, 1)
	assert.Equal(t, uint64(100), spends[0].Quantity)
}

// -------------------------------------------------------------------------
// Governance / Ariadne / candidate tests
// -------------------------------------------------------------------------

// buildGovOutput builds a plain ADA output at the given address carrying an
// inline datum. It is used for candidate-address tests where no policy token is
// required.
func buildGovOutput(
	t *testing.T,
	addr string,
	datumCbor []byte,
) lcommon.TransactionOutput {
	t.Helper()
	out, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(addr).
		WithLovelace(2_000_000).
		WithDatum(datumCbor).
		Build()
	require.NoError(t, err)
	return out
}

// buildPolicyOutput builds an output that carries a token under policyHex at addr.
func buildPolicyOutput(
	t *testing.T,
	addr, policyHex string,
	datumCbor []byte,
) lcommon.TransactionOutput {
	t.Helper()
	policyBytes, err := hex.DecodeString(policyHex)
	require.NoError(t, err)
	out, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(addr).
		WithLovelace(2_000_000).
		WithAssets(mockledger.Asset{PolicyId: policyBytes, AssetName: []byte("t"), Amount: 1}).
		WithDatum(datumCbor).
		Build()
	require.NoError(t, err)
	return out
}

// setupGovIndexer creates an Indexer wired for governance / Ariadne / candidate
// scanning, backed by the given SQLite store.
func setupGovIndexer(t *testing.T, store *testStore) *Indexer {
	t.Helper()
	idx, err := New(Config{
		Metadata: store,
		SlotTimer: timestampFunc(func(slot uint64) (time.Time, error) {
			return time.UnixMilli(int64(slot)), nil
		}),
		Logger: slog.New(
			slog.NewTextHandler(os.Stderr, nil),
		),
		TechnicalCommitteeAddress:   testMappingAddr,
		TechnicalCommitteePolicyID:  testGovPolicyID,
		CouncilAddress:              testCouncilAddr,
		CouncilPolicyID:             testCouncilPolicyID,
		PermissionedCandidatePolicy: testPermPolicyID,
		CommitteeCandidateAddress:   testMappingAddr,
		SlotToEpoch: func(slot uint64) (uint64, error) {
			return slot / 100, nil
		},
	})
	require.NoError(t, err)
	return idx
}

func candidateTestKey(
	t *testing.T,
	txHash string,
	outputIndex uint32,
) candidateKey {
	t.Helper()
	txHashBytes, err := hex.DecodeString(txHash)
	require.NoError(t, err)
	var key candidateKey
	copy(key.TxHash[:], txHashBytes)
	key.OutputIndex = outputIndex
	return key
}

// TestGovernanceTechnicalCommitteeDatum verifies that an output at the
// Technical Committee address carrying the TC policy token and an inline
// datum is stored in midnight_governance_datums with datum_type =
// "technical_committee".
func TestGovernanceTechnicalCommitteeDatum(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)
	// Must carry the TC policy token for the governance scan to trigger.
	govOut := buildPolicyOutput(t, testMappingAddr, testGovPolicyID, datum)
	dummyIn := buildInput(t, pad32("f0000001"), 0)
	tx := buildTx(
		t,
		pad32("f0000002"),
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{govOut},
	)

	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0x01),
			[]lcommon.Transaction{tx},
			1_000,
		),
	)

	rows := governanceDatums(t, store, "")
	require.Len(t, rows, 1)
	assert.Equal(
		t,
		models.MidnightGovernanceDatumTypeTechnicalCommittee,
		rows[0].DatumType,
	)
	assert.Equal(t, uint64(1), rows[0].BlockNumber)
	assert.Equal(t, datum, rows[0].Datum)
}

// TestGovernanceCouncilDatum verifies that an output at the Council address
// carrying the Council policy token and an inline datum is stored with
// datum_type = "council".
func TestGovernanceCouncilDatum(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)
	// Must carry the Council policy token for the governance scan to trigger.
	govOut := buildPolicyOutput(t, testCouncilAddr, testCouncilPolicyID, datum)
	dummyIn := buildInput(t, pad32("c0000001"), 0)
	tx := buildTx(
		t,
		pad32("c0000002"),
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{govOut},
	)

	require.NoError(
		t,
		idx.processBlock(
			testBlock(2, 200, 0x02),
			[]lcommon.Transaction{tx},
			2_000,
		),
	)

	rows := governanceDatums(
		t,
		store,
		models.MidnightGovernanceDatumTypeCouncil,
	)
	require.Len(t, rows, 1)
	assert.Equal(t, datum, rows[0].Datum)
}

// TestGovernanceTwoOutputsProduceTwoRows verifies that two governance outputs
// in the same block both produce independent DB rows (INSERT, not upsert).
func TestGovernanceTwoOutputsProduceTwoRows(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum1 := simpleDatumCbor(t)
	encoded2, err := cbor.Encode(uint64(2))
	require.NoError(t, err)
	datum2 := encoded2

	// Both outputs carry the TC policy token so the governance scan triggers.
	out1 := buildPolicyOutput(t, testMappingAddr, testGovPolicyID, datum1)
	out2 := buildPolicyOutput(t, testMappingAddr, testGovPolicyID, datum2)
	dummyIn := buildInput(t, pad32("d0000001"), 0)
	tx := buildTx(
		t,
		pad32("d0000002"),
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{out1, out2},
	)

	require.NoError(
		t,
		idx.processBlock(
			testBlock(3, 300, 0x03),
			[]lcommon.Transaction{tx},
			3_000,
		),
	)

	rows := governanceDatums(t, store, "")
	require.Len(
		t,
		rows,
		2,
		"each governance output must produce its own DB row",
	)
}

// TestGovernanceDatumReplayIdempotent verifies that replaying the same block
// does not duplicate the same governance output after restart/backfill overlap.
func TestGovernanceDatumReplayIdempotent(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)
	govOut := buildPolicyOutput(t, testMappingAddr, testGovPolicyID, datum)
	dummyIn := buildInput(t, pad32("e0000001"), 0)
	txHash := pad32("e0000002")
	tx := buildTx(
		t,
		txHash,
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{govOut},
	)
	block := testBlock(9, 900, 0x09)

	require.NoError(
		t,
		idx.processBlock(block, []lcommon.Transaction{tx}, 9_000),
	)
	require.NoError(
		t,
		idx.processBlock(block, []lcommon.Transaction{tx}, 9_000),
	)

	rows := governanceDatums(t, store, "")
	require.Len(t, rows, 1)
	assert.Equal(
		t,
		models.MidnightGovernanceDatumTypeTechnicalCommittee,
		rows[0].DatumType,
	)
	assert.Equal(t, uint32(0), rows[0].OutputIndex)
	expectedTxHash, err := hex.DecodeString(txHash)
	require.NoError(t, err)
	assert.Equal(t, expectedTxHash, rows[0].TxHash)
}

// TestAriadneParamsDeduplicated verifies that re-scanning the same Ariadne
// datum does not trigger a second DB write, but a changed datum does get
// persisted (updating the existing row for the current epoch via upsert).
func TestAriadneParamsDeduplicated(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datumA := simpleDatumCbor(t)
	encoded2, err := cbor.Encode(uint64(99))
	require.NoError(t, err)
	datumB := encoded2

	dummyIn := buildInput(t, pad32("a0000001"), 0)

	// Block 1: first Ariadne output with datumA.
	out1 := buildPolicyOutput(t, testOtherAddr, testPermPolicyID, datumA)
	tx1 := buildTx(
		t,
		pad32("a0000002"),
		[]lcommon.TransactionInput{dummyIn},
		[]lcommon.TransactionOutput{out1},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0x11),
			[]lcommon.Transaction{tx1},
			1_000,
		),
	)

	params := ariadneParams(t, store)
	require.Len(t, params, 1, "first Ariadne datum must be stored")
	assert.Equal(t, datumA, params[0].Datum)

	// Block 2: same datumA again — in-memory dedup must prevent a second write.
	dummyIn2 := buildInput(t, pad32("a0000003"), 0)
	out2 := buildPolicyOutput(t, testOtherAddr, testPermPolicyID, datumA)
	tx2 := buildTx(
		t,
		pad32("a0000004"),
		[]lcommon.TransactionInput{dummyIn2},
		[]lcommon.TransactionOutput{out2},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(2, 200, 0x22),
			[]lcommon.Transaction{tx2},
			2_000,
		),
	)

	params = ariadneParams(t, store)
	require.Len(
		t,
		params,
		1,
		"duplicate Ariadne datum must not produce a second row",
	)

	// Block 3: new datumB — changed datum must reach the store (upserts the epoch row).
	dummyIn3 := buildInput(t, pad32("a0000005"), 0)
	out3 := buildPolicyOutput(t, testOtherAddr, testPermPolicyID, datumB)
	tx3 := buildTx(
		t,
		pad32("a0000006"),
		[]lcommon.TransactionInput{dummyIn3},
		[]lcommon.TransactionOutput{out3},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(3, 300, 0x33),
			[]lcommon.Transaction{tx3},
			3_000,
		),
	)

	// processBlock resolves epochs via SlotToEpoch (slot/100 in tests), so each
	// block uses its correct epoch key. Block 1 → epoch 1 (datumA), block 2 →
	// epoch 2 (dup, no write), block 3 → epoch 3 (datumB). Two distinct rows.
	params = ariadneParams(t, store)
	require.Len(
		t,
		params,
		2,
		"each distinct epoch with a new datum produces its own row",
	)
	assert.Equal(t, datumA, params[0].Datum, "epoch 1 row must hold datumA")
	assert.Equal(t, datumB, params[1].Datum, "epoch 3 row must hold datumB")

	// Verify that lastAriadneDatum was updated to datumB so a subsequent
	// repeat of datumB would be deduplicated.
	idx.mu.RLock()
	lastDatum := idx.lastAriadneDatum
	idx.mu.RUnlock()
	assert.Equal(t, datumB, lastDatum)
}

// TestBackfillUsesResolvedEpochForAriadne exercises the startup/backfill path:
// with SlotToEpoch available before ledger processing starts, Ariadne params
// are stored under the real block epoch instead of defaulting to epoch 0.
func TestBackfillUsesResolvedEpochForAriadne(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)
	tx := buildTx(
		t,
		pad32("ba000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("ba000000"), 0)},
		[]lcommon.TransactionOutput{
			buildPolicyOutput(t, testOtherAddr, testPermPolicyID, datum),
		},
	)
	block := testBlock(7, 250, 0xB7)
	idx.config.BlockIterator = func(startSlot, endSlot uint64, fn func(models.Block) error) error {
		assert.Equal(t, uint64(0), startSlot)
		return fn(block)
	}
	idx.config.blockDecoder = func(got models.Block) ([]lcommon.Transaction, error) {
		assert.Equal(t, block.Number, got.Number)
		return []lcommon.Transaction{tx}, nil
	}

	require.NoError(t, idx.Backfill())

	params, err := store.GetMidnightAriadneParamsByEpoch(2, nil)
	require.NoError(t, err)
	require.NotNil(t, params)
	assert.Equal(t, datum, params.Datum)

	epochZero, err := store.GetMidnightAriadneParamsByEpoch(0, nil)
	require.NoError(t, err)
	assert.Nil(
		t,
		epochZero,
		"backfill must not write Ariadne params under epoch 0",
	)
}

// TestProcessBlockEpochResolutionErrorSkipsEpochKeyedWrites verifies that a
// SlotToEpoch failure stops processing before Ariadne/candidate epoch rows can
// be written with epoch 0 or stale context.
func TestProcessBlockEpochResolutionErrorSkipsEpochKeyedWrites(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)
	idx.config.SlotToEpoch = func(uint64) (uint64, error) {
		return 0, errors.New("epoch cache not ready")
	}

	datum := simpleDatumCbor(t)
	tx := buildTx(
		t,
		pad32("be000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("be000000"), 0)},
		[]lcommon.TransactionOutput{
			buildPolicyOutput(t, testOtherAddr, testPermPolicyID, datum),
		},
	)

	err := idx.processBlock(
		testBlock(8, 250, 0xB8),
		[]lcommon.Transaction{tx},
		2_500,
	)
	require.Error(t, err)
	assert.ErrorContains(t, err, "epoch resolution required")

	ariadneRows := ariadneParams(t, store)
	assert.Empty(t, ariadneRows)

	candidateRows := epochCandidateSnapshots(t, store)
	assert.Empty(t, candidateRows)
}

// TestAriadneRollbackRestoresPriorEpochState verifies that rollback undoes
// Ariadne upserts and refreshes the in-memory dedupe datum.
func TestAriadneRollbackRestoresPriorEpochState(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datumA := simpleDatumCbor(t)
	datumB, err := cbor.Encode(uint64(99))
	require.NoError(t, err)
	datumC, err := cbor.Encode(uint64(100))
	require.NoError(t, err)

	outA := buildPolicyOutput(t, testOtherAddr, testPermPolicyID, datumA)
	txA := buildTx(
		t,
		pad32("ab000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("ab000000"), 0)},
		[]lcommon.TransactionOutput{outA},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0xA1),
			[]lcommon.Transaction{txA},
			1_000,
		),
	)

	outB := buildPolicyOutput(t, testOtherAddr, testPermPolicyID, datumB)
	txB := buildTx(
		t,
		pad32("ab000002"),
		[]lcommon.TransactionInput{buildInput(t, pad32("ab000003"), 0)},
		[]lcommon.TransactionOutput{outB},
	)
	block2 := testBlock(2, 150, 0xA2)
	require.NoError(
		t,
		idx.processBlock(block2, []lcommon.Transaction{txB}, 1_500),
	)

	params, err := store.GetMidnightAriadneParamsByEpoch(1, nil)
	require.NoError(t, err)
	require.NotNil(t, params)
	assert.Equal(t, datumB, params.Datum)

	restarted := setupGovIndexer(t, store)
	apply, err := restarted.rollbackAriadne(nil, block2.Number)
	require.NoError(t, err)
	restarted.mu.Lock()
	apply()
	restarted.mu.Unlock()

	params, err = store.GetMidnightAriadneParamsByEpoch(1, nil)
	require.NoError(t, err)
	require.NotNil(t, params)
	assert.Equal(
		t,
		datumA,
		params.Datum,
		"rollback must restore the overwritten epoch row",
	)
	restarted.mu.RLock()
	assert.Equal(t, datumA, restarted.lastAriadneDatum)
	restarted.mu.RUnlock()

	outC := buildPolicyOutput(t, testOtherAddr, testPermPolicyID, datumC)
	txC := buildTx(
		t,
		pad32("ab000004"),
		[]lcommon.TransactionInput{buildInput(t, pad32("ab000005"), 0)},
		[]lcommon.TransactionOutput{outC},
	)
	block3 := testBlock(3, 200, 0xA3)
	require.NoError(
		t,
		restarted.processBlock(block3, []lcommon.Transaction{txC}, 2_000),
	)

	restartedAgain := setupGovIndexer(t, store)
	apply, err = restartedAgain.rollbackAriadne(nil, block3.Number)
	require.NoError(t, err)
	restartedAgain.mu.Lock()
	apply()
	restartedAgain.mu.Unlock()

	params, err = store.GetMidnightAriadneParamsByEpoch(2, nil)
	require.NoError(t, err)
	assert.Nil(
		t,
		params,
		"rollback must delete an epoch row created by the rolled-back block",
	)
	restartedAgain.mu.RLock()
	assert.Equal(t, datumA, restartedAgain.lastAriadneDatum)
	restartedAgain.mu.RUnlock()
}

// TestCandidateAddRemove verifies the in-memory candidate set lifecycle:
// an output at the candidate address is added, a spend removes it, and
// an epoch transition snapshots the remaining state.
func TestCandidateAddRemove(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)

	// Block 1: add two candidates at testMappingAddr (candidate address).
	txHash1 := pad32("ca000001")
	txHash2 := pad32("ca000002")
	dummyIn1 := buildInput(t, pad32("ca000000"), 0)
	dummyIn2 := buildInput(t, pad32("ca000009"), 0)
	out1 := buildGovOutput(t, testMappingAddr, datum)
	out2 := buildGovOutput(t, testMappingAddr, datum)
	tx1 := buildTx(
		t,
		txHash1,
		[]lcommon.TransactionInput{dummyIn1},
		[]lcommon.TransactionOutput{out1},
	)
	tx2 := buildTx(
		t,
		txHash2,
		[]lcommon.TransactionInput{dummyIn2},
		[]lcommon.TransactionOutput{out2},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0xCA),
			[]lcommon.Transaction{tx1, tx2},
			1_000,
		),
	)

	idx.mu.RLock()
	require.Len(
		t,
		idx.candidates,
		2,
		"two candidate UTxOs must be tracked after block 1",
	)
	idx.mu.RUnlock()

	// Block 2: spend candidate 1.
	spendIn := buildInput(t, txHash1, 0)
	spendTx := buildTx(
		t,
		pad32("ca000003"),
		[]lcommon.TransactionInput{spendIn},
		[]lcommon.TransactionOutput{anyOutput(t)},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(2, 150, 0xCB),
			[]lcommon.Transaction{spendTx},
			2_000,
		),
	)

	idx.mu.RLock()
	require.Len(
		t,
		idx.candidates,
		1,
		"spent candidate must be removed from the in-memory set",
	)
	idx.mu.RUnlock()

	// Epoch transition: snapshot must contain the one remaining candidate.
	idx.mu.Lock()
	err := idx.advanceEpochLocked(2, 2, nil)
	idx.mu.Unlock()
	require.NoError(t, err)

	snapshots := epochCandidateSnapshots(t, store)
	require.Len(
		t,
		snapshots,
		1,
		"epoch transition must write a candidate snapshot",
	)
	assert.Equal(t, uint64(1), snapshots[0].Epoch)

	var entries []CandidateEntry
	require.NoError(t, fxcbor.Unmarshal(snapshots[0].CandidatesCbor, &entries))
	require.Len(t, entries, 1)
}

// TestCandidateRegistrationProvenance_PersistedAndDecodable verifies that
// creating a candidate UTxO durably records its block/slot/tx-index and the
// creating transaction's inputs, and that the CBOR round-trips through
// DecodeCandidateInputsCbor exactly as written.
func TestCandidateRegistrationProvenance_PersistedAndDecodable(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)
	txHash := pad32("cafe0001")
	in1Hash := pad32("cafe0000")
	in2Hash := pad32("cafe0002")
	createTx := buildTx(
		t,
		txHash,
		[]lcommon.TransactionInput{
			buildInput(t, in1Hash, 0),
			buildInput(t, in2Hash, 3),
		},
		[]lcommon.TransactionOutput{buildGovOutput(t, testMappingAddr, datum)},
	)
	// A leading, unrelated tx so the candidate-creating tx lands at index 1,
	// proving TxIndex is the tx's position and not just hardcoded to 0.
	otherTx := buildTx(
		t,
		pad32("cafe0003"),
		[]lcommon.TransactionInput{buildInput(t, pad32("cafe0004"), 0)},
		[]lcommon.TransactionOutput{anyOutput(t)},
	)
	block := testBlock(7, 777, 0xF7)
	require.NoError(
		t,
		idx.processBlock(
			block,
			[]lcommon.Transaction{otherTx, createTx},
			1_000,
		),
	)

	txHashBytes, err := hex.DecodeString(txHash)
	require.NoError(t, err)

	rows := committeeCandidateRegistrations(t, store)
	require.Len(t, rows, 1)
	row := rows[0]
	assert.Equal(t, txHashBytes, row.TxHash)
	assert.Equal(t, uint32(0), row.OutputIndex)
	assert.Equal(t, block.Number, row.BlockNumber)
	assert.Equal(t, block.Slot, row.SlotNumber)
	assert.Equal(
		t,
		uint32(1),
		row.TxIndex,
		"candidate tx is the second tx in the block",
	)

	refs, err := DecodeCandidateInputsCbor(row.TxInputsCbor)
	require.NoError(t, err)
	require.Len(t, refs, 2)
	in1HashBytes, err := hex.DecodeString(in1Hash)
	require.NoError(t, err)
	in2HashBytes, err := hex.DecodeString(in2Hash)
	require.NoError(t, err)
	assert.Equal(t, in1HashBytes, refs[0].TxHash)
	assert.Equal(t, uint32(0), refs[0].Index)
	assert.Equal(t, in2HashBytes, refs[1].TxHash)
	assert.Equal(t, uint32(3), refs[1].Index)
}

// decodableBlockCbor returns the CBOR and block type of a real, decodable
// block from the shared immutable test fixtures. Used where a rollback test
// needs block.Decode() to succeed (testBlock produces CBOR-less blocks that
// fail to decode).
func decodableBlockCbor(t *testing.T) ([]byte, uint) {
	t.Helper()
	imm, err := immutable.New("../../database/immutable/testdata")
	require.NoError(t, err)
	it, err := imm.BlocksFromPoint(ocommon.Point{})
	require.NoError(t, err)
	defer it.Close()
	b, err := it.Next()
	require.NoError(t, err)
	require.NotNil(t, b)
	// Sanity: the fixture block must actually decode.
	_, err = ledger.NewBlockFromCbor(b.Type, b.Cbor)
	require.NoError(t, err)
	return b.Cbor, b.Type
}

// TestCandidateRegistrationProvenance_RollbackDeletesOnDecodeSuccess verifies
// that rolling back a decodable block deletes the committee-candidate
// registration rows it wrote, so a re-applied block at the same height
// doesn't see stale provenance.
func TestCandidateRegistrationProvenance_RollbackDeletesOnDecodeSuccess(
	t *testing.T,
) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)
	txHash := pad32("cafe1001")
	createTx := buildTx(
		t,
		txHash,
		[]lcommon.TransactionInput{buildInput(t, pad32("cafe1000"), 0)},
		[]lcommon.TransactionOutput{buildGovOutput(t, testMappingAddr, datum)},
	)
	// Process the candidate under a block whose CBOR/type make block.Decode()
	// succeed, so rollbackBlock takes the create-removal + provenance-delete
	// path. The fixture block's own transactions are unrelated to our
	// candidate; the registration delete is keyed by block number, and the
	// in-memory create removal simply finds nothing matching to remove.
	cborData, blockType := decodableBlockCbor(t)
	block := testBlock(1, 100, 0xC7)
	block.Cbor = cborData
	block.Type = blockType
	require.NoError(
		t,
		idx.processBlock(block, []lcommon.Transaction{createTx}, 1_000),
	)

	before := committeeCandidateRegistrations(t, store)
	require.Len(t, before, 1, "registration row must exist before rollback")

	idx.rollbackBlock(block)

	after := committeeCandidateRegistrations(t, store)
	assert.Empty(
		t,
		after,
		"registration row must be deleted after a decode-success rollback",
	)
}

// TestCandidateRegistrationProvenance_RollbackRetainsOnDecodeFailure guards
// the fix for the decode-failure inconsistency: when a rolled-back block
// cannot be decoded, its created candidates cannot be removed from the
// in-memory set, so their registration provenance rows must be RETAINED.
// Deleting them would let a later epoch snapshot emit those candidates with
// missing tx_inputs/slot_number/tx_index/block_number.
func TestCandidateRegistrationProvenance_RollbackRetainsOnDecodeFailure(
	t *testing.T,
) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)
	txHash := pad32("cafe2001")
	createTx := buildTx(
		t,
		txHash,
		[]lcommon.TransactionInput{buildInput(t, pad32("cafe2000"), 0)},
		[]lcommon.TransactionOutput{buildGovOutput(t, testMappingAddr, datum)},
	)
	// testBlock carries no CBOR, so block.Decode() fails inside rollbackBlock.
	block := testBlock(1, 100, 0xC8)
	require.NoError(
		t,
		idx.processBlock(block, []lcommon.Transaction{createTx}, 1_000),
	)

	key := candidateTestKey(t, txHash, 0)
	idx.mu.RLock()
	_, trackedBefore := idx.candidates[key]
	idx.mu.RUnlock()
	require.True(
		t,
		trackedBefore,
		"candidate must be in memory before rollback",
	)

	idx.rollbackBlock(block)

	// The in-memory candidate remains (decode failure can't remove it)...
	idx.mu.RLock()
	_, trackedAfter := idx.candidates[key]
	idx.mu.RUnlock()
	assert.True(
		t,
		trackedAfter,
		"decode failure leaves the created candidate in memory",
	)

	// ...so its provenance row must remain too, keeping the two consistent.
	after := committeeCandidateRegistrations(t, store)
	require.Len(
		t,
		after,
		1,
		"registration row must be retained when the candidate can't be removed from memory",
	)
}

// TestCandidateRollbackRestoresSpentAndRemovesCreated verifies candidate
// rollback safety: undoing a block restores candidates it spent and removes
// candidate outputs created by the rolled-back block.
func TestCandidateRollbackRestoresSpentAndRemovesCreated(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)

	txHash1 := pad32("ca100001")
	createOut1 := buildGovOutput(t, testMappingAddr, datum)
	createTx1 := buildTx(
		t,
		txHash1,
		[]lcommon.TransactionInput{buildInput(t, pad32("ca100000"), 0)},
		[]lcommon.TransactionOutput{createOut1},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0xC1),
			[]lcommon.Transaction{createTx1},
			1_000,
		),
	)

	txHash2 := pad32("ca100002")
	spendAndCreateTx := buildTx(
		t,
		txHash2,
		[]lcommon.TransactionInput{buildInput(t, txHash1, 0)},
		[]lcommon.TransactionOutput{buildGovOutput(t, testMappingAddr, datum)},
	)
	block2 := testBlock(2, 200, 0xC2)
	require.NoError(
		t,
		idx.processBlock(
			block2,
			[]lcommon.Transaction{spendAndCreateTx},
			2_000,
		),
	)

	key1 := candidateTestKey(t, txHash1, 0)
	key2 := candidateTestKey(t, txHash2, 0)

	idx.mu.RLock()
	_, hasKey1AfterApply := idx.candidates[key1]
	_, hasKey2AfterApply := idx.candidates[key2]
	idx.mu.RUnlock()
	assert.False(
		t,
		hasKey1AfterApply,
		"spent candidate must be absent after applying block 2",
	)
	assert.True(
		t,
		hasKey2AfterApply,
		"new candidate must be present after applying block 2",
	)

	apply, err := idx.rollbackCandidateSpends(nil, block2.Number)
	require.NoError(t, err)
	idx.mu.Lock()
	apply()
	idx.removeCandidateCreates([]lcommon.Transaction{spendAndCreateTx})
	idx.mu.Unlock()
	remainingRemovals, err := store.FindMidnightCandidateRemovalsByBlock(
		nil,
		block2.Number,
	)
	require.NoError(t, err)
	hasRemovalLog := len(remainingRemovals) > 0

	idx.mu.RLock()
	restoredDatum, hasKey1AfterRollback := idx.candidates[key1]
	_, hasKey2AfterRollback := idx.candidates[key2]
	idx.mu.RUnlock()

	assert.True(
		t,
		hasKey1AfterRollback,
		"spent candidate must be restored after rollback",
	)
	assert.Equal(t, datum, restoredDatum)
	assert.False(
		t,
		hasKey2AfterRollback,
		"candidate created by rolled-back block must be removed",
	)
	assert.False(
		t,
		hasRemovalLog,
		"rollback removal log must be cleared after use",
	)
}

// TestCandidateRollbackDeletesPersistedSnapshots verifies that candidate
// rollback removes persisted epoch snapshots that may contain stale candidates.
func TestCandidateRollbackDeletesPersistedSnapshots(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	datum := simpleDatumCbor(t)
	txHash := pad32("ca200001")
	createTx := buildTx(
		t,
		txHash,
		[]lcommon.TransactionInput{buildInput(t, pad32("ca200000"), 0)},
		[]lcommon.TransactionOutput{buildGovOutput(t, testMappingAddr, datum)},
	)
	block := testBlock(1, 100, 0xD1)
	require.NoError(
		t,
		idx.processBlock(block, []lcommon.Transaction{createTx}, 1_000),
	)

	boundaryBlock := testBlock(2, 200, 0xD2)
	require.NoError(t, idx.processBlock(boundaryBlock, nil, 2_000))

	snapshots := epochCandidateSnapshots(t, store)
	require.Len(t, snapshots, 1, "snapshot must exist before rollback")
	assert.Equal(t, uint64(1), snapshots[0].Epoch)
	assert.Equal(t, boundaryBlock.Number, snapshots[0].BlockNumber)

	apply, err := idx.rollbackCandidateSnapshots(nil, boundaryBlock)
	require.NoError(t, err)
	idx.mu.Lock()
	apply()
	idx.mu.Unlock()

	snapshots = epochCandidateSnapshots(t, store)
	assert.Empty(
		t,
		snapshots,
		"rollback must delete stale persisted candidate snapshots",
	)

	idx.mu.RLock()
	assert.False(
		t,
		idx.hasSnapshotEpoch,
		"snapshot marker must allow future snapshot rewrite",
	)
	idx.mu.RUnlock()
}

// TestCandidateRollbackDecodeFailureDeletesSnapshots verifies that snapshot
// rows for the rolled-back block are cleaned up even when the block cannot be
// decoded.  Snapshot cleanup only requires block.Number, so it runs before the
// decode attempt; a decode failure must not leave stale snapshot rows.
func TestCandidateRollbackDecodeFailureDeletesSnapshots(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	block := testBlock(3, 300, 0xD3)
	require.NoError(
		t,
		store.UpsertMidnightEpochCandidates(
			nil,
			&models.MidnightEpochCandidates{
				Epoch:          2,
				BlockNumber:    block.Number,
				CandidatesCbor: []byte{0x80},
			},
		),
	)

	idx.rollbackBlock(block)

	snapshots := epochCandidateSnapshots(t, store)
	require.Len(
		t,
		snapshots,
		0,
		"snapshot for rolled-back block must be deleted even on decode failure",
	)
}

// TestCandidateEmptySnapshot verifies that an epoch transition with no
// candidates still writes a snapshot row (empty candidate set).
func TestCandidateEmptySnapshot(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	idx.mu.Lock()
	// cold-start init: sets currentEpoch=0, hasCurrentEpoch=true
	initErr := idx.advanceEpochLocked(0, 0, nil)
	// advance to epoch 1, snapshots epoch 0
	advanceErr := idx.advanceEpochLocked(1, 1, nil)
	idx.mu.Unlock()
	require.NoError(t, initErr)
	require.NoError(t, advanceErr)

	snapshots := epochCandidateSnapshots(t, store)
	require.Len(
		t,
		snapshots,
		1,
		"epoch boundary must write a snapshot even with no candidates",
	)
	assert.Equal(t, uint64(0), snapshots[0].Epoch)
}

// TestEpochTransitionIdempotent verifies that advancing the epoch twice for
// the same epoch does not produce duplicate snapshot rows.
func TestEpochTransitionIdempotent(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)

	idx.mu.Lock()
	// cold-start init: sets currentEpoch=3, hasCurrentEpoch=true
	initErr := idx.advanceEpochLocked(3, 0, nil)
	// advance to epoch 4, snapshots epoch 3
	advanceErr := idx.advanceEpochLocked(4, 42, nil)
	// no-op: same epoch, guard prevents a second snapshot
	repeatErr := idx.advanceEpochLocked(4, 42, nil)
	idx.mu.Unlock()
	require.NoError(t, initErr)
	require.NoError(t, advanceErr)
	require.NoError(t, repeatErr)

	snapshots := epochCandidateSnapshots(t, store)
	require.Len(
		t,
		snapshots,
		1,
		"advancing to the same epoch twice must not write a second snapshot row",
	)
}

// failingAfterNCreatesStore wraps a real store and fails the (n+1)th call to
// CreateMidnightAssetCreate, so a test can force processBlock to fail
// partway through a block that would otherwise write more than one row.
type failingAfterNCreatesStore struct {
	*testStore
	remaining int
}

func (s *failingAfterNCreatesStore) CreateMidnightAssetCreate(
	txn types.Txn,
	row *models.MidnightAssetCreate,
) error {
	if s.remaining <= 0 {
		return errors.New("injected failure")
	}
	s.remaining--
	return s.testStore.CreateMidnightAssetCreate(txn, row)
}

// TestProcessBlock_PartialFailureRollsBackWholeBlock verifies that when one
// transaction's write fails partway through a block, an earlier
// transaction's already-successful write in the SAME block is rolled back
// too, rather than left durably committed on its own. All of a block's
// midnight_* rows share one write transaction specifically so that readers
// paginating by (block_number, tx_index) never observe part of a block's
// rows without the rest. It also verifies the in-memory tracked-UTxO set is
// restored to its pre-block state, not left ahead of the rolled-back DB —
// the first tx's create adds a UTxO to idx.cNightUTxOs before the second
// tx's create fails, so without a restore that entry would linger in memory
// even though the DB never durably recorded it.
func TestProcessBlock_PartialFailureRollsBackWholeBlock(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	wrapped := &failingAfterNCreatesStore{testStore: store, remaining: 1}
	idx, err := New(Config{
		Metadata:        wrapped,
		Logger:          slog.New(slog.NewTextHandler(os.Stderr, nil)),
		CNightPolicyID:  testPolicyID,
		CNightAssetName: testAssetNameHex,
	})
	require.NoError(t, err)

	tx1 := buildTx(
		t,
		pad32("aa000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("aa000000"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 100),
		},
	)
	tx2 := buildTx(
		t,
		pad32("bb000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("bb000000"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 200),
		},
	)

	block := testBlock(1, 100, 0xAA)
	err = idx.processBlock(block, []lcommon.Transaction{tx1, tx2}, 1_000_000)
	require.Error(
		t,
		err,
		"the second tx's create must fail and abort the whole block",
	)

	rows := allAssetCreates(t, store)
	require.Empty(
		t,
		rows,
		"the first tx's successful write must be rolled back along with the second tx's failure",
	)

	idx.mu.RLock()
	defer idx.mu.RUnlock()
	require.Empty(
		t,
		idx.cNightUTxOs,
		"the first tx's in-memory UTxO must be undone along with its rolled-back DB row",
	)
}

// TestProcessBlock_PartialFailureDoesNotRecordMetrics verifies that
// blocksIndexed and eventsTotal stay at zero when a block fails and rolls
// back, even though one of its transactions wrote a row (tx1's create)
// before the second transaction's write failed and aborted the whole block.
// recordBlockEvents is called only after txn.Commit succeeds, specifically
// so a rolled-back block's counts never partially land in either metric.
func TestProcessBlock_PartialFailureDoesNotRecordMetrics(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	wrapped := &failingAfterNCreatesStore{testStore: store, remaining: 1}
	reg := prometheus.NewRegistry()
	idx, err := New(Config{
		Metadata:        wrapped,
		Logger:          slog.New(slog.NewTextHandler(os.Stderr, nil)),
		CNightPolicyID:  testPolicyID,
		CNightAssetName: testAssetNameHex,
		PromRegistry:    reg,
	})
	require.NoError(t, err)

	tx1 := buildTx(
		t,
		pad32("aa000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("aa000000"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 100),
		},
	)
	tx2 := buildTx(
		t,
		pad32("bb000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("bb000000"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 200),
		},
	)

	block := testBlock(1, 100, 0xAA)
	err = idx.processBlock(block, []lcommon.Transaction{tx1, tx2}, 1_000_000)
	require.Error(
		t,
		err,
		"the second tx's create must fail and abort the whole block",
	)

	assert.Equal(
		t,
		float64(0),
		testutil.ToFloat64(idx.metrics.blocksIndexed),
		"a rolled-back block must not increment blocksIndexed",
	)
	assert.Equal(
		t,
		float64(0),
		testutil.ToFloat64(idx.metrics.eventsTotal.WithLabelValues("create")),
		"tx1's successful-then-rolled-back create must not be counted",
	)
}

// TestProcessBlock_PartialFailureLeavesUnrelatedStateIntact verifies that
// undoing a failed block's mutations touches only the keys that block
// itself wrote, not the whole tracked-UTxO map. A prior, already-committed
// block's entry must survive a later block's rollback untouched — the
// journal records per-key pre-block values instead of cloning and
// restoring the entire live map, so this also demonstrates the undo cost
// scales with what the failed block changed, not with total tracked state.
func TestProcessBlock_PartialFailureLeavesUnrelatedStateIntact(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	wrapped := &failingAfterNCreatesStore{testStore: store, remaining: 2}
	idx, err := New(Config{
		Metadata:        wrapped,
		Logger:          slog.New(slog.NewTextHandler(os.Stderr, nil)),
		CNightPolicyID:  testPolicyID,
		CNightAssetName: testAssetNameHex,
	})
	require.NoError(t, err)

	// Block 1 succeeds outright and leaves a durably tracked UTxO.
	seedTx := buildTx(
		t,
		pad32("11000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("11000000"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 50),
		},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0x11),
			[]lcommon.Transaction{seedTx},
			1_000,
		),
	)

	idx.mu.RLock()
	require.Len(t, idx.cNightUTxOs, 1, "block 1's create must be tracked")
	idx.mu.RUnlock()

	// Block 2's first tx succeeds, its second fails, aborting the block.
	tx1 := buildTx(
		t,
		pad32("aa000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("aa000000"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 100),
		},
	)
	tx2 := buildTx(
		t,
		pad32("bb000001"),
		[]lcommon.TransactionInput{buildInput(t, pad32("bb000000"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 200),
		},
	)
	err = idx.processBlock(
		testBlock(2, 200, 0x22),
		[]lcommon.Transaction{tx1, tx2},
		2_000,
	)
	require.Error(t, err, "block 2's second tx must fail and abort the block")

	idx.mu.RLock()
	defer idx.mu.RUnlock()
	require.Len(
		t,
		idx.cNightUTxOs,
		1,
		"block 1's unrelated, already-committed UTxO must survive block 2's rollback untouched",
	)
}

// candidateSpendAndEpochAdvanceFixture applies, through idx, a block that
// creates a candidate and a second block that spends it one epoch later, and
// returns the second block, its transactions, and the spent candidate's key
// and datum.
func candidateSpendAndEpochAdvanceFixture(
	t *testing.T,
	idx *Indexer,
	prefix string,
) (models.Block, []lcommon.Transaction, candidateKey, []byte) {
	t.Helper()
	datum := simpleDatumCbor(t)
	createHash := pad32(prefix + "01")
	createTx := buildTx(
		t,
		createHash,
		[]lcommon.TransactionInput{buildInput(t, pad32(prefix+"00"), 0)},
		[]lcommon.TransactionOutput{buildGovOutput(t, testMappingAddr, datum)},
	)
	require.NoError(
		t,
		idx.processBlock(
			testBlock(1, 100, 0xE1),
			[]lcommon.Transaction{createTx},
			1_000,
		),
	)
	spendTx := buildTx(
		t,
		pad32(prefix+"02"),
		[]lcommon.TransactionInput{buildInput(t, createHash, 0)},
		[]lcommon.TransactionOutput{buildGovOutput(t, testOtherAddr, datum)},
	)
	block := testBlock(2, 200, 0xE2)
	txs := []lcommon.Transaction{spendTx}
	require.NoError(t, idx.processBlock(block, txs, 2_000))
	return block, txs, candidateTestKey(t, createHash, 0), datum
}

// TestRollbackAfterRestartRestoresCandidateAndEpoch shows that the candidate
// removal and epoch transition rollback journals survive a process restart: a
// block that spent a candidate and advanced the epoch is rolled back by a new
// Indexer over the same store, and re-applying it advances the epoch again.
func TestRollbackAfterRestartRestoresCandidateAndEpoch(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)
	block2, txs, key, datum := candidateSpendAndEpochAdvanceFixture(
		t, idx, "ca30",
	)

	restarted := setupGovIndexer(t, store)
	// The test block carries no CBOR, so the created candidates cannot be
	// removed and the rollback reports itself incomplete; the journals are
	// still consumed.
	require.ErrorIs(t, restarted.rollbackBlock(block2), errIncompleteRollback)

	restarted.mu.RLock()
	require.Equal(
		t,
		datum,
		restarted.candidates[key],
		"the candidate spent by the rolled-back block must be restored",
	)
	require.True(t, restarted.hasCurrentEpoch)
	require.Equal(
		t,
		uint64(1),
		restarted.currentEpoch,
		"the epoch must return to its pre-transition value",
	)
	restarted.mu.RUnlock()

	require.NoError(t, restarted.processBlock(block2, txs, 2_000))
	snapshots := epochCandidateSnapshots(t, store)
	require.NotEmpty(t, snapshots)
	require.Equal(
		t,
		uint64(1),
		snapshots[len(snapshots)-1].Epoch,
		"re-applying the block must advance from the restored epoch and snapshot it",
	)
}

func TestEpochJournalSurvivesReplayAfterRestart(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)
	block, txs, _, _ := candidateSpendAndEpochAdvanceFixture(t, idx, "ca60")
	restarted := setupGovIndexer(t, store)
	require.NoError(t, restarted.processBlock(block, txs, 2_000))
	transition, err := store.GetMidnightEpochTransitionByBlock(nil, block.Number)
	require.NoError(t, err)
	require.NotNil(t, transition)
	require.True(t, transition.PreviousExists)
	require.Equal(t, uint64(1), transition.PreviousEpoch)
	require.ErrorIs(t, restarted.rollbackBlock(block), errIncompleteRollback)
	require.True(t, restarted.hasCurrentEpoch)
	require.Equal(t, uint64(1), restarted.currentEpoch)
	require.NoError(t, restarted.processBlock(block, txs, 2_000))
	snapshots := epochCandidateSnapshots(t, store)
	require.NotEmpty(t, snapshots)
	require.Equal(t, uint64(1), snapshots[len(snapshots)-1].Epoch)
}

// failingEpochJournalStore fails the epoch-transition journal delete while
// fail is set.
type failingEpochJournalStore struct {
	*testStore
	fail atomic.Bool
}

func (s *failingEpochJournalStore) DeleteMidnightEpochTransitionsByBlock(
	txn types.Txn,
	blockNumber uint64,
) error {
	if s.fail.Load() {
		return errors.New("injected epoch transition journal failure")
	}
	return s.testStore.DeleteMidnightEpochTransitionsByBlock(txn, blockNumber)
}

// TestRollbackBlockIsAtomicAndRetryable shows that a rollback failing part-way
// leaves the database journals and the in-memory state untouched and returns
// the error, and that the retry then completes.
func TestRollbackBlockIsAtomicAndRetryable(t *testing.T) {
	t.Parallel()
	store := &failingEpochJournalStore{testStore: setupTestStore(t)}
	idx, err := New(Config{
		Metadata: store,
		Logger: slog.New(
			slog.NewTextHandler(os.Stderr, nil),
		),
		TechnicalCommitteeAddress:   testMappingAddr,
		TechnicalCommitteePolicyID:  testGovPolicyID,
		CouncilAddress:              testCouncilAddr,
		CouncilPolicyID:             testCouncilPolicyID,
		PermissionedCandidatePolicy: testPermPolicyID,
		CommitteeCandidateAddress:   testMappingAddr,
		SlotToEpoch: func(slot uint64) (uint64, error) {
			return slot / 100, nil
		},
	})
	require.NoError(t, err)
	block2, _, key, datum := candidateSpendAndEpochAdvanceFixture(
		t, idx, "ca40",
	)

	store.fail.Store(true)
	require.ErrorContains(
		t,
		idx.rollbackBlock(block2),
		"injected epoch transition journal failure",
	)
	idx.mu.RLock()
	_, restored := idx.candidates[key]
	epoch := idx.currentEpoch
	idx.mu.RUnlock()
	require.False(t, restored, "a failed rollback must not restore memory")
	require.Equal(t, uint64(2), epoch)
	removals, err := store.FindMidnightCandidateRemovalsByBlock(
		nil,
		block2.Number,
	)
	require.NoError(t, err)
	require.Len(t, removals, 1, "a failed rollback must keep the spend journal")
	transition, err := store.GetMidnightEpochTransitionByBlock(
		nil,
		block2.Number,
	)
	require.NoError(t, err)
	require.NotNil(t, transition)

	store.fail.Store(false)
	require.ErrorIs(t, idx.rollbackBlock(block2), errIncompleteRollback)
	idx.mu.RLock()
	require.Equal(t, datum, idx.candidates[key])
	require.Equal(t, uint64(1), idx.currentEpoch)
	idx.mu.RUnlock()
	removals, err = store.FindMidnightCandidateRemovalsByBlock(
		nil,
		block2.Number,
	)
	require.NoError(t, err)
	require.Empty(t, removals)
	transition, err = store.GetMidnightEpochTransitionByBlock(
		nil,
		block2.Number,
	)
	require.NoError(t, err)
	require.Nil(t, transition)
}

// TestProcessBlockPrunesRollbackJournalsBeyondDepth shows that the persisted
// journals are bounded to the rollback window while the current block's own
// entries are kept.
func TestProcessBlockPrunesRollbackJournalsBeyondDepth(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)
	block2, _, _, _ := candidateSpendAndEpochAdvanceFixture(t, idx, "ca50")

	far := testBlock(block2.Number+candidateRollbackDepth+1, 300, 0xE3)
	require.NoError(t, idx.processBlock(far, nil, 3_000))

	removals, err := store.FindMidnightCandidateRemovalsByBlock(
		nil,
		block2.Number,
	)
	require.NoError(t, err)
	require.Empty(t, removals, "journal rows beyond the depth must be pruned")
	old, err := store.GetMidnightEpochTransitionByBlock(nil, block2.Number)
	require.NoError(t, err)
	require.Nil(t, old)
	current, err := store.GetMidnightEpochTransitionByBlock(nil, far.Number)
	require.NoError(t, err)
	require.NotNil(t, current, "the block's own transition must be kept")
}

func TestRollbackColdStartEpochAfterRestart(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	idx := setupGovIndexer(t, store)
	block := models.Block{Number: 1, Slot: 2_000}
	require.NoError(t, idx.processBlock(block, nil, 2_000))
	require.True(t, idx.hasCurrentEpoch)
	restarted := setupGovIndexer(t, store)
	next := models.Block{Number: 2, Slot: 2_100}
	require.NoError(t, restarted.processBlock(next, nil, 2_100))
	require.ErrorIs(t, restarted.rollbackBlock(next), errIncompleteRollback)
	require.ErrorIs(t, restarted.rollbackBlock(block), errIncompleteRollback)
	require.False(
		t,
		restarted.hasCurrentEpoch,
		"rolling back the first block must restore the uninitialized epoch",
	)
	require.NoError(
		t,
		restarted.processBlock(
			models.Block{Number: 1, Slot: 1_000},
			nil,
			1_000,
		),
	)
	require.Equal(t, uint64(10), restarted.currentEpoch)
	require.Empty(
		t,
		epochCandidateSnapshots(t, store),
		"a replacement first block must not snapshot a removed branch's epoch",
	)
}

// updateCheckpoint persists a checkpoint without indexing a block, to seed
// state a test wants to start from.
func (idx *Indexer) updateCheckpoint(slot uint64) error {
	cp := &models.BackfillCheckpoint{
		Phase:    midnightCheckpointPhase,
		LastSlot: slot,
	}
	if err := idx.config.Metadata.SetBackfillCheckpoint(cp, nil); err != nil {
		return err
	}
	idx.checkpointSlot = slot
	idx.metrics.setCheckpoint(slot)
	return nil
}

// checkpointFailStore fails every checkpoint write.
type checkpointFailStore struct {
	*testStore
}

func (checkpointFailStore) SetBackfillCheckpoint(
	*models.BackfillCheckpoint,
	types.Txn,
) error {
	return errors.New("checkpoint write failed")
}

// A block's rows and its checkpoint commit together. If the checkpoint cannot
// be written, no row may remain above the persisted checkpoint, or a rollback
// of that block after a restart would be discarded as having nothing to undo.
func TestApplyCommitsRowsAndCheckpointTogether(t *testing.T) {
	t.Parallel()
	store := setupTestStore(t)
	block := testBlock(1, 100, 0xaa)
	tx := buildTx(
		t, pad32("aa"),
		[]lcommon.TransactionInput{buildInput(t, pad32("c0"), 0)},
		[]lcommon.TransactionOutput{
			buildCNightOutput(t, testPolicyID, testAssetNameHex, 500),
		},
	)
	build := func(md metadata.MetadataStore) *Indexer {
		t.Helper()
		cfg := setupIndexer(t, store).config
		cfg.Metadata = md
		cfg.BlockIterator = func(uint64, uint64, func(models.Block) error) error {
			return nil
		}
		cfg.ResolveCommittedBlock = func(b models.Block) (*models.Block, error) {
			return &b, nil
		}
		cfg.BlockTransactions = func(context.Context, models.Block) ([]lcommon.Transaction, error) {
			return []lcommon.Transaction{tx}, nil
		}
		cfg.FatalErrorFunc = func(error) {}
		idx, err := New(cfg)
		require.NoError(t, err)
		return idx
	}

	failing := build(checkpointFailStore{store})
	require.True(t, failing.indexApply(block))
	require.Empty(t, allAssetCreates(t, store), "rows committed without their checkpoint")
	require.Zero(t, failing.checkpointSlot)

	ok := build(store)
	require.True(t, ok.indexApply(block))
	require.Len(t, allAssetCreates(t, store), 1)
	cp, err := store.GetBackfillCheckpoint(midnightCheckpointPhase, nil)
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, block.Slot, cp.LastSlot)
	require.Equal(t, block.Slot, ok.checkpointSlot)
}
