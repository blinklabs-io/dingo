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
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

var benchmarkDiscardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

const storageModeBenchmarkStartSlot = 10000

const storageModeBenchmarkMemTableSize = 256 << 20

const storageModeBenchmarkSkippedInputHash = "e3ca57e8f323265742a8f4e79ff9af884c9ff8719bd4f7788adaea4c33ba07b6"

const storageModeBenchmarkSkippedInputIndex = 3

const blockProcessingBenchmarkFixtureBlockCount = 4096

// openImmutableTestDB opens the immutable test database
func openImmutableTestDB(b testing.TB) *immutable.ImmutableDb {
	b.Helper()
	immDb, err := immutable.New("../database/immutable/testdata")
	if err != nil {
		b.Fatal(err)
	}
	return immDb
}

// fixturePointsFromSlots resolves each requested slot to the exact point of
// the first fixture block at or after it, discarding repeats.
//
// ImmutableDb.GetBlock compares the stored hash against the point's hash, so
// a point carrying no hash matches nothing however real its slot is. The
// fixture's blocks are also 20 slots apart, so most slots hold no block of
// their own. BlockIterator seeks on slot alone and ignores the hash, which
// makes it the only way to turn a slot into a point GetBlock will accept.
func fixturePointsFromSlots(
	b *testing.B,
	immDb *immutable.ImmutableDb,
	slots []uint64,
) []ocommon.Point {
	b.Helper()
	points := make([]ocommon.Point, 0, len(slots))
	seen := make(map[string]struct{}, len(slots))
	for _, slot := range slots {
		block := firstFixtureBlockFrom(b, immDb, slot)
		if block == nil {
			continue
		}
		if _, dup := seen[string(block.Hash)]; dup {
			continue
		}
		seen[string(block.Hash)] = struct{}{}
		points = append(points, ocommon.NewPoint(block.Slot, block.Hash))
	}
	return points
}

// fixturePointsFrom returns the points of up to count consecutive fixture
// blocks at or after startSlot.
func fixturePointsFrom(
	b *testing.B,
	immDb *immutable.ImmutableDb,
	startSlot uint64,
	count int,
) []ocommon.Point {
	b.Helper()
	iter, err := immDb.BlocksFromPoint(ocommon.NewPoint(startSlot, nil))
	if err != nil {
		b.Fatalf("open fixture iterator at slot %d: %v", startSlot, err)
	}
	defer func() { _ = iter.Close() }()
	points := make([]ocommon.Point, 0, count)
	for len(points) < count {
		block, err := iter.Next()
		if err != nil {
			b.Fatalf("read fixture block after slot %d: %v", startSlot, err)
		}
		if block == nil {
			break
		}
		points = append(points, ocommon.NewPoint(block.Slot, block.Hash))
	}
	if len(points) == 0 {
		b.Fatalf("fixture holds no block at or after slot %d", startSlot)
	}
	return points
}

// firstFixtureBlockFrom returns the first fixture block at or after slot, or
// nil when the fixture ends before it.
func firstFixtureBlockFrom(
	b *testing.B,
	immDb *immutable.ImmutableDb,
	slot uint64,
) *immutable.Block {
	b.Helper()
	iter, err := immDb.BlocksFromPoint(ocommon.NewPoint(slot, nil))
	if err != nil {
		b.Fatalf("open fixture iterator at slot %d: %v", slot, err)
	}
	defer func() { _ = iter.Close() }()
	block, err := iter.Next()
	if err != nil {
		b.Fatalf("read fixture block at or after slot %d: %v", slot, err)
	}
	return block
}

// seedBlocksAtPoints stores each fixture block in db, looking it up by its
// own point, and returns the number stored. Block indexes run sequentially
// from database.BlockInitialIndex so a benchmark can query the seeded blocks
// by index.
//
// It fails the benchmark when nothing was stored. A query benchmark that
// times an empty database measures the miss path its NoData twin already
// covers, and publishes that timing as though the fixture had been read.
//
// Seeding writes to the block store only. Accounts, pools, DReps, datums,
// protocol parameters, nonces and registrations are produced by applying a
// block, not by storing one, so a benchmark querying one of those tables
// seeds it separately through the seedFixture* helpers below.
func seedBlocksAtPoints(
	b *testing.B,
	db *database.Database,
	immDb *immutable.ImmutableDb,
	points []ocommon.Point,
) int {
	b.Helper()
	seeded := 0
	for _, point := range points {
		block, err := immDb.GetBlock(point)
		if err != nil {
			b.Fatalf("read fixture block at slot %d: %v", point.Slot, err)
		}
		if block == nil {
			b.Fatalf(
				"fixture holds no block at slot %d with hash %x",
				point.Slot,
				point.Hash,
			)
		}
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatalf("decode fixture block at slot %d: %v", block.Slot, err)
		}
		blockModel := models.Block{
			ID:       database.BlockInitialIndex + uint64(seeded),
			Slot:     block.Slot,
			Hash:     block.Hash,
			Number:   0,
			Type:     uint(ledgerBlock.Type()),
			PrevHash: ledgerBlock.PrevHash().Bytes(),
			Cbor:     ledgerBlock.Cbor(),
		}
		if err := db.BlockCreate(blockModel, nil); err != nil {
			b.Fatalf("store fixture block at slot %d: %v", block.Slot, err)
		}
		seeded++
	}
	if seeded == 0 {
		b.Fatal("seeded no blocks; benchmark would time an empty database")
	}
	return seeded
}

// Fixture windows for the RealData query benchmarks.
//
// Storing a block does not populate the tables those benchmarks read:
// accounts, pools, DReps, datums, protocol parameters, nonces and
// registrations are written when a block's transactions are applied, not when
// the block is stored. Each window below names the region of the immutable
// fixture that actually holds the record kind under test.
const (
	// fixtureTxWindowStartSlot opens the fixture's densest transaction
	// region: 128 blocks from here carry 608 transactions and 499 stake
	// registration certificates.
	fixtureTxWindowStartSlot = 675923
	fixtureTxWindowBlocks    = 128
	// fixtureTxWindowMaxTxs bounds setup time. Applying one transaction's
	// certificates costs roughly 3ms, so the whole window is several
	// seconds.
	fixtureTxWindowMaxTxs = 256

	// The fixture's pool registrations run from slot 680310 to 712919, far
	// more thinly than its stake registrations, so the pool window is wide
	// and seeds only the transactions that carry one.
	fixturePoolWindowBlocks = 1024

	// The fixture's first Plutus datum is at slot 732615.
	fixtureDatumWindowStartSlot = 732600
	fixtureDatumWindowBlocks    = 1024

	// The transaction window is a fan-out burst: 1024 consecutive outputs
	// there are paid to just two addresses, so a lookup by address would
	// return over a thousand rows and measure the fan-out rather than the
	// lookup. The UTxO window is a later, ordinary region where 1024
	// outputs spread over 357 addresses.
	fixtureUtxoWindowStartSlot = 1273523
	fixtureUtxoWindowBlocks    = 256
	// fixtureUtxoWindowMaxUtxos bounds UTxO setup time.
	fixtureUtxoWindowMaxUtxos = 1024

	// fixtureNonceWindowBlocks is how many fixture headers are folded into
	// stored block nonces.
	fixtureNonceWindowBlocks = 16

	// fixtureDrepCount is how many DRep rows are seeded from fixture stake
	// credentials.
	fixtureDrepCount = 10
)

// fixtureWindowBlock pairs a decoded fixture block with its own point. The
// name avoids shadowing the function-local fixtureBlock in
// utxo_prune_floor_test.go, which is an unrelated shape.
type fixtureWindowBlock struct {
	block ledger.Block
	point ocommon.Point
}

// fixtureBlockWindow returns up to count consecutive decoded fixture blocks at
// or after startSlot.
//
// BlocksFromPoint seeks on slot alone, while ImmutableDb.GetBlock compares the
// stored hash against the point's and so matches nothing for a point carrying
// no hash. Iterating is therefore the only way to turn a slot into blocks.
func fixtureBlockWindow(
	b *testing.B,
	immDb *immutable.ImmutableDb,
	startSlot uint64,
	count int,
) []fixtureWindowBlock {
	b.Helper()
	iter, err := immDb.BlocksFromPoint(ocommon.NewPoint(startSlot, nil))
	if err != nil {
		b.Fatalf("open fixture iterator at slot %d: %v", startSlot, err)
	}
	defer func() { _ = iter.Close() }()
	window := make([]fixtureWindowBlock, 0, count)
	for len(window) < count {
		raw, err := iter.Next()
		if err != nil {
			b.Fatalf("read fixture block after slot %d: %v", startSlot, err)
		}
		if raw == nil {
			break
		}
		decoded, err := ledger.NewBlockFromCbor(raw.Type, raw.Cbor)
		if err != nil {
			b.Fatalf("decode fixture block at slot %d: %v", raw.Slot, err)
		}
		window = append(window, fixtureWindowBlock{
			block: decoded,
			point: ocommon.NewPoint(raw.Slot, raw.Hash),
		})
	}
	if len(window) == 0 {
		b.Fatalf("fixture holds no block at or after slot %d", startSlot)
	}
	return window
}

// seededLedgerRecords holds the records a seeding helper actually wrote, so a
// benchmark queries rows that exist instead of a synthetic key that can only
// miss.
type seededLedgerRecords struct {
	txHashes      [][]byte
	stakeKeys     [][]byte
	poolKeyHashes []lcommon.PoolKeyHash
}

// txHasPoolRegistration reports whether tx carries a pool registration
// certificate.
func txHasPoolRegistration(tx lcommon.Transaction) bool {
	return slices.ContainsFunc(
		tx.Certificates(),
		func(cert lcommon.Certificate) bool {
			_, ok := cert.(*lcommon.PoolRegistrationCertificate)
			return ok
		},
	)
}

// seedFixtureTransactions applies fixture transactions through
// Database.SetTransactionMetadataOnly, which writes the transaction row and
// its certificates -- and through those the account, pool, pool_registration
// and stake_registration rows -- without the blob offsets a full block apply
// requires. A nil keep applies every transaction in the window.
//
// certDeposits is empty rather than nil deliberately.
// applyTransactionCertificates rejects only a nil map, and the deposit in
// force at these slots is not recoverable from the immutable fixture, so an
// absent entry stores SQL NULL. That is what the Mithril gap path does for the
// same reason; substituting a current protocol parameter would record a figure
// the chain never charged.
func seedFixtureTransactions(
	b *testing.B,
	db *database.Database,
	immDb *immutable.ImmutableDb,
	startSlot uint64,
	blockCount int,
	maxTxs int,
	keep func(lcommon.Transaction) bool,
) seededLedgerRecords {
	b.Helper()
	window := fixtureBlockWindow(b, immDb, startSlot, blockCount)
	records := seededLedgerRecords{}
	certDeposits := map[int]uint64{}
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	err := txn.Do(func(t *database.Txn) error {
		for _, entry := range window {
			for idx, tx := range entry.block.Transactions() {
				if len(records.txHashes) >= maxTxs {
					return nil
				}
				if keep != nil && !keep(tx) {
					continue
				}
				if err := db.SetTransactionMetadataOnly(context.Background(),
					tx,
					entry.point,
					// #nosec G115 -- transaction index within a block
					uint32(idx),
					certDeposits,
					t, 0,
				); err != nil {
					return err
				}
				records.txHashes = append(records.txHashes, tx.Hash().Bytes())
				for _, cert := range tx.Certificates() {
					switch typed := cert.(type) {
					case *lcommon.StakeRegistrationCertificate:
						records.stakeKeys = append(
							records.stakeKeys,
							typed.StakeCredential.Credential.Bytes(),
						)
					case *lcommon.PoolRegistrationCertificate:
						records.poolKeyHashes = append(
							records.poolKeyHashes,
							typed.Operator,
						)
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		b.Fatalf("seed fixture transactions from slot %d: %v", startSlot, err)
	}
	if len(records.txHashes) == 0 {
		b.Fatalf("fixture window at slot %d holds no transaction", startSlot)
	}
	return records
}

// seedFixtureUtxos writes fixture transaction outputs to the metadata UTxO
// table and to the blob store. Both are required: UtxosByAddress and
// UtxoByRef resolve the output CBOR through the blob store and fail with
// ErrUtxoCborUnavailable when only the metadata row exists.
func seedFixtureUtxos(
	b *testing.B,
	db *database.Database,
	immDb *immutable.ImmutableDb,
	startSlot uint64,
	blockCount int,
	maxUtxos int,
) ([]models.Utxo, []ledger.Address) {
	b.Helper()
	window := fixtureBlockWindow(b, immDb, startSlot, blockCount)
	seeded := make([]models.Utxo, 0, maxUtxos)
	addrs := make([]ledger.Address, 0, maxUtxos)
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	err := txn.Do(func(t *database.Txn) error {
		for _, entry := range window {
			for _, tx := range entry.block.Transactions() {
				for _, produced := range tx.Produced() {
					if len(seeded) >= maxUtxos {
						return nil
					}
					model, err := models.UtxoLedgerToModel(
						produced,
						entry.point.Slot,
					)
					if err != nil {
						return err
					}
					if err := db.CreateUtxo(context.Background(), t, &model); err != nil {
						return err
					}
					if err := db.Blob().SetUtxo(
						t.Blob(),
						model.TxId,
						model.OutputIdx,
						produced.Output.Cbor(),
					); err != nil {
						return err
					}
					seeded = append(seeded, model)
					addrs = append(addrs, produced.Output.Address())
				}
			}
		}
		return nil
	})
	if err != nil {
		b.Fatalf("seed fixture UTxOs from slot %d: %v", startSlot, err)
	}
	if len(seeded) == 0 {
		b.Fatalf("fixture window at slot %d produces no output", startSlot)
	}
	return seeded, addrs
}

// seedFixtureDatums stores the Plutus data carried by fixture transaction
// witnesses under its own hash, and returns the hashes stored.
func seedFixtureDatums(
	b *testing.B,
	db *database.Database,
	immDb *immutable.ImmutableDb,
	startSlot uint64,
	blockCount int,
) []lcommon.Blake2b256 {
	b.Helper()
	window := fixtureBlockWindow(b, immDb, startSlot, blockCount)
	var hashes []lcommon.Blake2b256
	// A datum's column names its bytes by position in the block that carries
	// them, so the block is stored for the read to resolve and located for
	// the write.
	points := make([]ocommon.Point, 0, len(window))
	for _, entry := range window {
		points = append(points, entry.point)
	}
	seedBlocksAtPoints(b, db, immDb, points)
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	err := txn.Do(func(t *database.Txn) error {
		for _, entry := range window {
			locator, err := types.NewBlockPayloadLocator(
				entry.point.Slot,
				entry.point.Hash,
				entry.block.Cbor(),
			)
			if err != nil {
				return err
			}
			if setter, ok := t.Metadata().(types.PayloadLocatorSetter); ok {
				setter.SetPayloadLocator(locator)
			}
			for _, tx := range entry.block.Transactions() {
				witnesses := tx.Witnesses()
				if witnesses == nil {
					continue
				}
				for _, datum := range witnesses.PlutusData() {
					raw := datum.Cbor()
					hash := lcommon.Blake2b256Hash(raw)
					if err := db.Metadata().SetDatum(
						hash,
						raw,
						entry.point.Slot,
						t.Metadata(),
					); err != nil {
						return err
					}
					hashes = append(hashes, hash)
				}
			}
		}
		return nil
	})
	if err != nil {
		b.Fatalf("seed fixture datums from slot %d: %v", startSlot, err)
	}
	if len(hashes) == 0 {
		b.Fatalf("fixture window at slot %d carries no Plutus datum", startSlot)
	}
	return hashes
}

// previewNodeConfig loads the committed preview node configuration. The
// immutable fixture is preview chain data, so preview's genesis is the right
// source for protocol parameters and for the era nonce calculators.
func previewNodeConfig(b *testing.B) *cardano.CardanoNodeConfig {
	b.Helper()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromFile(
		"../config/cardano/preview/config.json",
	)
	if err != nil {
		b.Fatalf("load preview node config: %v", err)
	}
	return nodeConfig
}

// seedPreviewPParams stores the Shelley protocol parameters derived from the
// committed preview genesis at each requested epoch. No fixture block carries
// protocol parameters: the node writes them at an era transition from the
// genesis configuration, which is what this reproduces.
func seedPreviewPParams(
	b *testing.B,
	db *database.Database,
	epochs []uint64,
) {
	b.Helper()
	nodeConfig := previewNodeConfig(b)
	pparams, err := eras.HardForkShelley(nodeConfig, nil)
	if err != nil {
		b.Fatalf("derive preview Shelley protocol parameters: %v", err)
	}
	encoded, err := cbor.Encode(pparams)
	if err != nil {
		b.Fatalf("encode protocol parameters: %v", err)
	}
	genesis := nodeConfig.ShelleyGenesis()
	if genesis == nil {
		b.Fatal("preview node config carries no Shelley genesis")
	}
	// #nosec G115 -- epochLength is a positive genesis constant
	epochLength := uint64(genesis.EpochLength)
	for _, epoch := range epochs {
		if err := db.Metadata().SetPParams(
			encoded,
			epoch*epochLength,
			epoch,
			ledger.EraIdShelley,
			nil,
		); err != nil {
			b.Fatalf(
				"store protocol parameters for epoch %d: %v",
				epoch,
				err,
			)
		}
	}
}

// seedFixtureBlockNonces folds each fixture header's VRF output into a rolling
// nonce with that block era's own etaV calculator and stores it against the
// block's real point.
//
// The fold starts from a zero seed rather than the chain's epoch nonce, which
// the immutable fixture does not carry. The lookup key -- the point -- is real
// either way, and the nonce value is opaque to GetBlockNonce.
func seedFixtureBlockNonces(
	b *testing.B,
	db *database.Database,
	immDb *immutable.ImmutableDb,
	startSlot uint64,
	blockCount int,
) []ocommon.Point {
	b.Helper()
	nodeConfig := previewNodeConfig(b)
	window := fixtureBlockWindow(b, immDb, startSlot, blockCount)
	points := make([]ocommon.Point, 0, len(window))
	rolling := make([]byte, 32)
	for _, entry := range window {
		eraId := uint(entry.block.Era().Id)
		calculate := fixtureEtaVFunc(b, eraId)
		nonce, err := calculate(nodeConfig, rolling, entry.block)
		if err != nil {
			b.Fatalf(
				"calculate etaV at slot %d: %v",
				entry.point.Slot,
				err,
			)
		}
		rolling = nonce
		if err := db.Metadata().SetBlockNonce(
			entry.point.Hash,
			entry.point.Slot,
			nonce,
			false,
			nil,
		); err != nil {
			b.Fatalf(
				"store block nonce at slot %d: %v",
				entry.point.Slot,
				err,
			)
		}
		points = append(points, entry.point)
	}
	return points
}

// fixtureEtaVFunc returns the etaV calculator for an era ID.
func fixtureEtaVFunc(
	b *testing.B,
	eraId uint,
) func(*cardano.CardanoNodeConfig, []byte, ledger.Block) ([]byte, error) {
	b.Helper()
	for i := range eras.Eras {
		if eras.Eras[i].Id != eraId {
			continue
		}
		if eras.Eras[i].CalculateEtaVFunc == nil {
			b.Fatalf("era ID %d has no etaV calculator", eraId)
		}
		return eras.Eras[i].CalculateEtaVFunc
	}
	b.Fatalf("unknown era ID %d", eraId)
	return nil
}

// seedFixtureDreps registers one DRep per supplied credential.
//
// The immutable fixture holds Alonzo and Babbage blocks only, so it carries no
// Conway DRep registration certificate to apply. The credentials are the
// fixture's own stake credentials and the rows are created directly.
func seedFixtureDreps(
	b *testing.B,
	db *database.Database,
	credentials [][]byte,
	slot uint64,
) [][]byte {
	b.Helper()
	seeded := make([][]byte, 0, len(credentials))
	for _, credential := range credentials {
		if err := db.Metadata().CreateDrep(nil, &models.Drep{
			Credential: credential,
			AddedSlot:  slot,
			Active:     true,
		}); err != nil {
			b.Fatalf("create DRep %x: %v", credential, err)
		}
		seeded = append(seeded, credential)
	}
	if len(seeded) == 0 {
		b.Fatal("seeded no DReps; benchmark would time a miss")
	}
	return seeded
}

// distinctStakeKeys returns up to limit distinct stake credentials.
func distinctStakeKeys(
	b *testing.B,
	stakeKeys [][]byte,
	limit int,
) [][]byte {
	b.Helper()
	seen := make(map[string]struct{}, limit)
	ret := make([][]byte, 0, limit)
	for _, key := range stakeKeys {
		if _, dup := seen[string(key)]; dup {
			continue
		}
		seen[string(key)] = struct{}{}
		ret = append(ret, key)
		if len(ret) == limit {
			break
		}
	}
	if len(ret) == 0 {
		b.Fatal("fixture window registered no stake credential")
	}
	return ret
}

// distinctPoolKeyHashes returns up to limit distinct pool key hashes.
func distinctPoolKeyHashes(
	b *testing.B,
	hashes []lcommon.PoolKeyHash,
	limit int,
) []lcommon.PoolKeyHash {
	b.Helper()
	seen := make(map[string]struct{}, limit)
	ret := make([]lcommon.PoolKeyHash, 0, limit)
	for _, hash := range hashes {
		key := string(hash.Bytes())
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		ret = append(ret, hash)
		if len(ret) == limit {
			break
		}
	}
	if len(ret) == 0 {
		b.Fatal("fixture window registered no pool")
	}
	return ret
}

// fixtureStakeCredentials returns up to limit distinct stake credentials that
// the fixture's own registration certificates carry, without writing anything.
func fixtureStakeCredentials(
	b *testing.B,
	immDb *immutable.ImmutableDb,
	startSlot uint64,
	blockCount int,
	limit int,
) [][]byte {
	b.Helper()
	var keys [][]byte
	for _, entry := range fixtureBlockWindow(b, immDb, startSlot, blockCount) {
		for _, tx := range entry.block.Transactions() {
			for _, cert := range tx.Certificates() {
				registration, ok := cert.(*lcommon.StakeRegistrationCertificate)
				if !ok {
					continue
				}
				keys = append(
					keys,
					registration.StakeCredential.Credential.Bytes(),
				)
			}
		}
	}
	return distinctStakeKeys(b, keys, limit)
}

func fixtureEraTransitionPoints(
	b *testing.B,
	immDb *immutable.ImmutableDb,
) []ocommon.Point {
	b.Helper()
	iterator, err := immDb.BlocksFromPoint(ocommon.NewPoint(0, nil))
	if err != nil {
		b.Fatalf("open era-transition fixture iterator: %v", err)
	}
	defer func() { _ = iterator.Close() }()
	points := make([]ocommon.Point, 0, 8)
	seenEras := make(map[uint]struct{})
	for range 100_000 {
		block, err := iterator.Next()
		if err != nil {
			b.Fatalf("read era-transition fixture: %v", err)
		}
		if block == nil {
			break
		}
		if _, seen := seenEras[block.Type]; seen {
			continue
		}
		seenEras[block.Type] = struct{}{}
		points = append(points, ocommon.NewPoint(block.Slot, block.Hash))
	}
	if len(points) < 2 {
		b.Fatalf(
			"fixture contains %d era(s); era-transition benchmark needs at least two",
			len(points),
		)
	}
	return points
}

func seedBlocksFromSlots(
	b *testing.B,
	db *database.Database,
	immDb *immutable.ImmutableDb,
	slots []uint64,
) int {
	b.Helper()
	return seedBlocksAtPoints(
		b,
		db,
		immDb,
		fixturePointsFromSlots(b, immDb, slots),
	)
}

// BenchmarkBlockMemoryUsage benchmarks memory usage per block processed
func BenchmarkBlockMemoryUsage(b *testing.B) {
	b.ReportAllocs()

	// Open the immutable database with real Cardano preview testnet data
	immDb, err := immutable.New("../database/immutable/testdata")
	if err != nil {
		b.Fatal(err)
	}

	// Get a few real blocks to process (use BlocksFromPoint iterator)
	originPoint := ocommon.NewPoint(0, nil) // Start from genesis
	iterator, err := immDb.BlocksFromPoint(originPoint)
	if err != nil {
		b.Fatal(err)
	}
	defer iterator.Close()

	// Get the first 10 blocks for benchmarking
	var realBlocks []*immutable.Block
	for i := range 10 {
		block, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			if i == 0 {
				b.Skip("No blocks available in testdata")
			}
			break
		}
		realBlocks = append(realBlocks, block)
	}

	if len(realBlocks) == 0 {
		b.Skip("No blocks available for benchmarking")
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark memory usage during real block processing
	for i := 0; b.Loop(); i++ {
		block := realBlocks[i%len(realBlocks)]

		// Decode block (this is where most memory allocation happens)
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			// Skip problematic blocks in benchmark
			continue
		}

		// Simulate typical block processing operations that allocate memory
		_ = ledgerBlock.Hash()
		_ = ledgerBlock.PrevHash()
		_ = ledgerBlock.Type()
		_ = ledgerBlock.Cbor()
	}
}

// BenchmarkUtxoLookupByAddressNoData benchmarks UTxO lookup by address on empty database
func BenchmarkUtxoLookupByAddressNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create a test address
	paymentKey := make([]byte, 28) // dummy 28-byte key hash
	stakeKey := make([]byte, 28)
	testAddr, err := ledger.NewAddressFromParts(0, 0, paymentKey, stakeKey)
	if err != nil {
		b.Fatal(err)
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for b.Loop() {
		_, err := db.UtxosByAddress(context.Background(),
			[]ledger.Address{testAddr},
			0,
			nil,
		)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUtxoLookupByAddressRealData benchmarks UTxO lookup by address
// against addresses the fixture's own transaction outputs were paid to
func BenchmarkUtxoLookupByAddressRealData(b *testing.B) {
	db, err := dbtest.NewDatabase(b, &database.Config{DataDir: "", Role: database.RoleIndexer})
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Seed the UTxO set from real fixture outputs
	immDb := openImmutableTestDB(b)
	_, addrs := seedFixtureUtxos(
		b,
		db,
		immDb,
		fixtureUtxoWindowStartSlot,
		fixtureUtxoWindowBlocks,
		fixtureUtxoWindowMaxUtxos,
	)

	// Confirm the query hits before timing it. A RealData benchmark that
	// measures the miss path publishes its NoData twin's figure under
	// another name.
	for _, addr := range addrs {
		found, err := db.UtxosByAddress(context.Background(),
			[]ledger.Address{addr},
			0,
			nil,
		)
		if err != nil {
			b.Fatal(err)
		}
		if len(found) == 0 {
			b.Fatalf("seeded address %s has no UTxO", addr.String())
		}
	}
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		if _, err := db.UtxosByAddress(context.Background(),
			[]ledger.Address{addrs[i%len(addrs)]},
			0,
			nil,
		); err != nil {
			b.Fatalf("UTxO address lookup: %v", err)
		}
	}
	b.ReportMetric(float64(len(addrs)), "utxos")
}

// BenchmarkUtxoLookupByRefNoData benchmarks UTxO lookup by reference on empty database
func BenchmarkUtxoLookupByRefNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create a test transaction reference
	testTxId := make([]byte, 32) // dummy 32-byte tx ID
	for i := range testTxId {
		testTxId[i] = byte(i % 256)
	}
	testOutputIdx := uint32(0)

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for b.Loop() {
		// UtxoByRef returns nil, ErrUtxoNotFound for missing UTxOs
		// This is expected and not an error for benchmarking
		_, err := db.UtxoByRef(context.Background(), testTxId, testOutputIdx, nil)
		if err != nil && !errors.Is(err, database.ErrUtxoNotFound) {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkUtxoLookupByRefRealData benchmarks UTxO lookup by reference against
// references the fixture's own transaction outputs are stored under
func BenchmarkUtxoLookupByRefRealData(b *testing.B) {
	db, err := dbtest.NewDatabase(b, &database.Config{DataDir: "", Role: database.RoleIndexer})
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Seed the UTxO set from real fixture outputs
	immDb := openImmutableTestDB(b)
	seeded, _ := seedFixtureUtxos(
		b,
		db,
		immDb,
		fixtureUtxoWindowStartSlot,
		fixtureUtxoWindowBlocks,
		fixtureUtxoWindowMaxUtxos,
	)

	// Confirm the query hits before timing it
	for _, utxo := range seeded {
		if _, err := db.UtxoByRef(context.Background(), utxo.TxId, utxo.OutputIdx, nil); err != nil {
			b.Fatalf(
				"seeded UTxO %x#%d is not readable: %v",
				utxo.TxId,
				utxo.OutputIdx,
				err,
			)
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		utxo := seeded[i%len(seeded)]
		if _, err := db.UtxoByRef(context.Background(), utxo.TxId, utxo.OutputIdx, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(seeded)), "utxos")
}

// BenchmarkBlockRetrievalByIndexNoData benchmarks block retrieval by index on empty database
func BenchmarkBlockRetrievalByIndexNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark retrieval (will return error for non-existent block)
	for b.Loop() {
		// BlockByIndex returns nil, ErrBlockNotFound for missing blocks
		// This is expected and not an error for benchmarking
		_, err := db.BlockByIndex(1, nil)
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkBlockRetrievalByIndexRealData benchmarks block retrieval by index against real seeded data
func BenchmarkBlockRetrievalByIndexRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Seed database with real blocks
	immDb := openImmutableTestDB(b)

	// Sample blocks from across the fixture
	sampleSlots := []uint64{1000, 5000, 10000, 50000, 100000}
	seeded := seedBlocksFromSlots(b, db, immDb, sampleSlots)
	b.Logf("Seeded %d fixture blocks", seeded)

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark retrieval against real seeded data
	for i := 0; b.Loop(); i++ {
		blockID := uint64((i % len(sampleSlots)) + 1)
		// BlockByIndex returns nil, ErrBlockNotFound for missing blocks
		// This is expected and not an error for benchmarking
		_, err := db.BlockByIndex(blockID, nil)
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkTransactionHistoryQueriesNoData benchmarks transaction lookup by hash on empty database
func BenchmarkTransactionHistoryQueriesNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create a test transaction hash
	testTxHash := make([]byte, 32) // dummy 32-byte hash
	for i := range testTxHash {
		testTxHash[i] = byte(i % 256)
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for b.Loop() {
		_, err := db.Metadata().GetTransactionByHash(testTxHash, nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkTransactionHistoryQueriesRealData benchmarks transaction lookup by
// hash against the fixture's own transactions
func BenchmarkTransactionHistoryQueriesRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Record real fixture transactions
	immDb := openImmutableTestDB(b)
	records := seedFixtureTransactions(
		b,
		db,
		immDb,
		fixtureTxWindowStartSlot,
		fixtureTxWindowBlocks,
		fixtureTxWindowMaxTxs,
		nil,
	)

	// Confirm the query hits before timing it
	for _, hash := range records.txHashes {
		seededTx, err := db.Metadata().GetTransactionByHash(hash, nil)
		if err != nil {
			b.Fatal(err)
		}
		if seededTx == nil {
			b.Fatalf("seeded transaction %x is not readable", hash)
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		hash := records.txHashes[i%len(records.txHashes)]
		if _, err := db.Metadata().GetTransactionByHash(hash, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkAccountLookupByStakeKeyNoData benchmarks account lookup by stake key on empty database
func BenchmarkAccountLookupByStakeKeyNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create a test stake key
	testStakeKey := make([]byte, 28) // 28-byte stake key hash
	for i := range testStakeKey {
		testStakeKey[i] = byte(i % 256)
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for b.Loop() {
		_, err := db.Metadata().
			GetAccountByCredential(0, testStakeKey, false, nil)
		if err != nil && !errors.Is(err, models.ErrAccountNotFound) {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkAccountLookupByStakeKeyRealData benchmarks account lookup by stake
// key against accounts the fixture's own registration certificates created
func BenchmarkAccountLookupByStakeKeyRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Apply real fixture certificates, which create the account rows
	immDb := openImmutableTestDB(b)
	records := seedFixtureTransactions(
		b,
		db,
		immDb,
		fixtureTxWindowStartSlot,
		fixtureTxWindowBlocks,
		fixtureTxWindowMaxTxs,
		nil,
	)
	stakeKeys := distinctStakeKeys(b, records.stakeKeys, 10)

	// Confirm the query hits before timing it
	for _, key := range stakeKeys {
		account, err := db.Metadata().GetAccountByCredential(0, key, false, nil)
		if err != nil {
			b.Fatal(err)
		}
		if account == nil {
			b.Fatalf("seeded account %x is not readable", key)
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		key := stakeKeys[i%len(stakeKeys)]
		_, err := db.Metadata().GetAccountByCredential(0, key, false, nil)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkPoolLookupByKeyHashNoData benchmarks pool lookup by key hash on empty database
func BenchmarkPoolLookupByKeyHashNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create a test pool key hash (28 bytes)
	testPoolKeyHash := lcommon.PoolKeyHash(make([]byte, 28))
	for i := range testPoolKeyHash {
		testPoolKeyHash[i] = byte(i % 256)
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for b.Loop() {
		_, err := db.Metadata().GetPool(testPoolKeyHash, false, nil)
		if err != nil && !errors.Is(err, models.ErrPoolNotFound) {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkPoolLookupByKeyHashRealData benchmarks pool lookup by key hash
// against pools the fixture's own registration certificates created
func BenchmarkPoolLookupByKeyHashRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Apply the fixture's pool registration certificates
	immDb := openImmutableTestDB(b)
	records := seedFixtureTransactions(
		b,
		db,
		immDb,
		fixtureTxWindowStartSlot,
		fixturePoolWindowBlocks,
		fixtureTxWindowMaxTxs,
		txHasPoolRegistration,
	)
	poolKeyHashes := distinctPoolKeyHashes(b, records.poolKeyHashes, 10)

	// Confirm the query hits before timing it
	for _, keyHash := range poolKeyHashes {
		pool, err := db.Metadata().GetPool(keyHash, false, nil)
		if err != nil {
			b.Fatal(err)
		}
		if pool == nil {
			b.Fatalf("seeded pool %x is not readable", keyHash.Bytes())
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		poolKeyHash := poolKeyHashes[i%len(poolKeyHashes)]
		_, err := db.Metadata().GetPool(poolKeyHash, false, nil)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkDRepLookupByKeyHashNoData benchmarks DRep lookup by key hash on empty database
func BenchmarkDRepLookupByKeyHashNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create a test DRep credential (32 bytes)
	testDRepCredential := make([]byte, 32)
	for i := range testDRepCredential {
		testDRepCredential[i] = byte(i % 256)
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for b.Loop() {
		_, err := db.Metadata().GetDrep(testDRepCredential, false, nil)
		if err != nil && !errors.Is(err, models.ErrDrepNotFound) {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkDRepLookupByKeyHashRealData benchmarks DRep lookup by key hash
// against registered DReps.
//
// The immutable fixture stops in Babbage and so holds no Conway DRep
// registration certificate to apply. The credentials are the fixture's own
// stake credentials and the DRep rows are created directly.
func BenchmarkDRepLookupByKeyHashRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Register DReps under real fixture credentials
	immDb := openImmutableTestDB(b)
	credentials := seedFixtureDreps(
		b,
		db,
		fixtureStakeCredentials(
			b,
			immDb,
			fixtureTxWindowStartSlot,
			fixtureTxWindowBlocks,
			fixtureDrepCount,
		),
		fixtureTxWindowStartSlot,
	)

	// Confirm the query hits before timing it
	for _, credential := range credentials {
		drep, err := db.Metadata().GetDrep(credential, false, nil)
		if err != nil {
			b.Fatal(err)
		}
		if drep == nil {
			b.Fatalf("seeded DRep %x is not readable", credential)
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		credential := credentials[i%len(credentials)]
		_, err := db.Metadata().GetDrep(credential, false, nil)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkDatumLookupByHashNoData benchmarks datum lookup by hash on empty database
func BenchmarkDatumLookupByHashNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create a test datum hash (32 bytes)
	testDatumHash := lcommon.Blake2b256(make([]byte, 32))
	for i := range testDatumHash {
		testDatumHash[i] = byte(i % 256)
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for b.Loop() {
		// In the sqlite implementation, GetDatum returns (nil, nil) for missing datums.
		// Receiving a nil datum with no error is expected here and not a failure.
		_, err := db.Metadata().GetDatum(testDatumHash, nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDatumLookupByHashRealData benchmarks datum lookup by hash against
// the Plutus data the fixture's own transaction witnesses carry
func BenchmarkDatumLookupByHashRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Store the fixture's Plutus data under its own hash
	immDb := openImmutableTestDB(b)
	hashes := seedFixtureDatums(
		b,
		db,
		immDb,
		fixtureDatumWindowStartSlot,
		fixtureDatumWindowBlocks,
	)

	// Confirm the query hits before timing it
	for _, hash := range hashes {
		datum, err := db.Metadata().GetDatum(hash, nil)
		if err != nil {
			b.Fatal(err)
		}
		if datum == nil {
			b.Fatalf("seeded datum %x is not readable", hash.Bytes())
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		hash := hashes[i%len(hashes)]
		if _, err := db.Metadata().GetDatum(hash, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkProtocolParametersLookupByEpochNoData benchmarks protocol parameters lookup by epoch on empty database
func BenchmarkProtocolParametersLookupByEpochNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create test epochs
	testEpochs := []uint64{1, 10, 50, 100, 200}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for i := 0; b.Loop(); i++ {
		epoch := testEpochs[i%len(testEpochs)]
		_, err := db.Metadata().GetPParams(epoch, ledger.EraIdShelley, nil)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkProtocolParametersLookupByEpochRealData benchmarks protocol
// parameters lookup by epoch against stored parameters
func BenchmarkProtocolParametersLookupByEpochRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Store the preview genesis parameters at each queried epoch
	testEpochs := []uint64{1, 10, 50, 100, 200}
	seedPreviewPParams(b, db, testEpochs)

	// Confirm the query hits before timing it
	for _, epoch := range testEpochs {
		rows, err := db.Metadata().GetPParams(epoch, ledger.EraIdShelley, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(rows) == 0 {
			b.Fatalf("seeded protocol parameters for epoch %d are not readable", epoch)
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		epoch := testEpochs[i%len(testEpochs)]
		_, err := db.Metadata().GetPParams(epoch, ledger.EraIdShelley, nil)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkBlockNonceLookupNoData benchmarks block nonce lookup on empty database
func BenchmarkBlockNonceLookupNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create test points (slot, hash)
	testPoints := make([]ocommon.Point, 10)
	for j := range testPoints {
		slot := uint64(1000 + j*1000)
		hash := make([]byte, 32)
		for i := range hash {
			hash[i] = byte((j*32 + i) % 256)
		}
		testPoints[j] = ocommon.NewPoint(slot, hash)
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for i := 0; b.Loop(); i++ {
		point := testPoints[i%len(testPoints)]
		// GetBlockNonce returns empty nonce for missing blocks
		// This is expected and not an error for benchmarking
		_, err := db.Metadata().GetBlockNonce(point, nil)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkBlockNonceLookupRealData benchmarks block nonce lookup against
// nonces stored at the fixture's own block points
func BenchmarkBlockNonceLookupRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Fold the fixture's own headers into stored block nonces
	immDb := openImmutableTestDB(b)
	points := seedFixtureBlockNonces(
		b,
		db,
		immDb,
		fixtureTxWindowStartSlot,
		fixtureNonceWindowBlocks,
	)

	// Confirm the query hits before timing it
	for _, point := range points {
		nonce, err := db.Metadata().GetBlockNonce(point, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(nonce) == 0 {
			b.Fatalf("seeded block nonce at slot %d is not readable", point.Slot)
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		point := points[i%len(points)]
		if _, err := db.Metadata().GetBlockNonce(point, nil); err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkStakeRegistrationLookupsNoData benchmarks stake registration lookups on empty database
func BenchmarkStakeRegistrationLookupsNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create test stake keys
	testStakeKeys := make([][]byte, 10)
	for j := range testStakeKeys {
		key := make([]byte, 28)
		for i := range key {
			key[i] = byte((j*28 + i) % 256)
		}
		testStakeKeys[j] = key
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for i := 0; b.Loop(); i++ {
		stakeKey := testStakeKeys[i%len(testStakeKeys)]
		_, err := db.Metadata().
			GetStakeRegistrationsByCredential(0, stakeKey, nil)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkStakeRegistrationLookupsRealData benchmarks stake registration
// lookups against the fixture's own registration certificates
func BenchmarkStakeRegistrationLookupsRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Apply real fixture certificates
	immDb := openImmutableTestDB(b)
	records := seedFixtureTransactions(
		b,
		db,
		immDb,
		fixtureTxWindowStartSlot,
		fixtureTxWindowBlocks,
		fixtureTxWindowMaxTxs,
		nil,
	)
	stakeKeys := distinctStakeKeys(b, records.stakeKeys, 10)

	// Confirm the query hits before timing it
	for _, key := range stakeKeys {
		registrations, err := db.Metadata().
			GetStakeRegistrationsByCredential(0, key, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(registrations) == 0 {
			b.Fatalf("seeded stake registration %x is not readable", key)
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		stakeKey := stakeKeys[i%len(stakeKeys)]
		_, err := db.Metadata().
			GetStakeRegistrationsByCredential(0, stakeKey, nil)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkPoolRegistrationLookupsNoData benchmarks pool registration lookups on empty database
func BenchmarkPoolRegistrationLookupsNoData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create test pool key hashes
	testPoolKeyHashes := make([]lcommon.PoolKeyHash, 10)
	for j := range testPoolKeyHashes {
		hash := make([]byte, 28)
		for i := range hash {
			hash[i] = byte((j*28 + i) % 256)
		}
		testPoolKeyHashes[j] = lcommon.PoolKeyHash(hash)
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark lookup (on empty database for now)
	for i := 0; b.Loop(); i++ {
		poolKeyHash := testPoolKeyHashes[i%len(testPoolKeyHashes)]
		_, err := db.Metadata().GetPoolRegistrations(poolKeyHash, nil)
		if err != nil {
			b.Fatalf("unexpected error: %v", err)
		}
	}
}

// BenchmarkPoolRegistrationLookupsRealData benchmarks pool registration
// lookups against the fixture's own pool registration certificates
func BenchmarkPoolRegistrationLookupsRealData(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Apply the fixture's pool registration certificates
	immDb := openImmutableTestDB(b)
	records := seedFixtureTransactions(
		b,
		db,
		immDb,
		fixtureTxWindowStartSlot,
		fixturePoolWindowBlocks,
		fixtureTxWindowMaxTxs,
		txHasPoolRegistration,
	)
	poolKeyHashes := distinctPoolKeyHashes(b, records.poolKeyHashes, 10)

	// Confirm the query hits before timing it
	for _, keyHash := range poolKeyHashes {
		registrations, err := db.Metadata().GetPoolRegistrations(keyHash, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(registrations) == 0 {
			b.Fatalf("seeded pool registration %x is not readable", keyHash.Bytes())
		}
	}

	// Reset timer after seeding
	b.ResetTimer()

	// Benchmark lookup against real seeded data
	for i := 0; b.Loop(); i++ {
		poolKeyHash := poolKeyHashes[i%len(poolKeyHashes)]
		if _, err := db.Metadata().GetPoolRegistrations(
			poolKeyHash,
			nil,
		); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkEraTransitionPerformance benchmarks processing blocks across Cardano era transitions
func BenchmarkEraTransitionPerformance(b *testing.B) {
	// Open immutable database
	immDb := openImmutableTestDB(b)

	// Sample blocks from different eras across the fixture. Processing them
	// in slot order naturally spans whatever era transitions it contains.
	var sampleSlots []uint64
	for slot := uint64(1); slot <= 200000; slot += 1000 {
		sampleSlots = append(sampleSlots, slot)
	}

	var blocks []*immutable.Block
	var currentEra uint = 999 // sentinel value
	for _, point := range fixturePointsFromSlots(b, immDb, sampleSlots) {
		block, err := immDb.GetBlock(point)
		if err != nil {
			b.Fatalf("read fixture block at slot %d: %v", point.Slot, err)
		}
		if block == nil {
			b.Fatalf("fixture block at slot %d not found", point.Slot)
		}

		// Include this block if it's a different era than the last one we processed
		// or if we haven't collected many blocks yet
		if block.Type != currentEra || len(blocks) < 20 {
			blocks = append(blocks, block)
			currentEra = block.Type
			if len(blocks) >= 50 { // Limit to reasonable number
				break
			}
		}
	}
	if len(blocks) == 0 {
		b.Fatal("collected no fixture blocks; benchmark would time an empty loop")
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark processing blocks across era transitions
	for b.Loop() {
		for _, block := range blocks {
			ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
			if err != nil {
				b.Fatal(err)
			}

			// Simulate basic block processing (just accessing key properties)
			_ = ledgerBlock.Hash()
			_ = ledgerBlock.PrevHash()
			_ = ledgerBlock.Type()
		}
	}
}

// BenchmarkEraTransitionPerformanceRealData reads and decodes stored fixture blocks at era boundaries.
func BenchmarkEraTransitionPerformanceRealData(b *testing.B) {
	db, err := dbtest.NewDatabase(b, &database.Config{DataDir: ""})
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)
	immDb := openImmutableTestDB(b)
	points := fixtureEraTransitionPoints(b, immDb)
	seeded := seedBlocksAtPoints(b, db, immDb, points)
	for _, point := range points {
		stored, err := database.BlockByPoint(context.Background(), db, point)
		if err != nil {
			b.Fatalf("read seeded block at slot %d: %v", point.Slot, err)
		}
		if !bytes.Equal(stored.Hash, point.Hash) {
			b.Fatalf("seeded block at slot %d has a different hash", point.Slot)
		}
	}
	b.ResetTimer()
	for b.Loop() {
		for _, point := range points {
			stored, err := database.BlockByPoint(context.Background(), db, point)
			if err != nil {
				b.Fatalf("read block at slot %d: %v", point.Slot, err)
			}
			ledgerBlock, err := ledger.NewBlockFromCbor(
				uint(stored.Type),
				stored.Cbor,
			)
			if err != nil {
				b.Fatalf("decode block at slot %d: %v", point.Slot, err)
			}
			_ = ledgerBlock.Hash()
			_ = ledgerBlock.PrevHash()
			_ = ledgerBlock.Type()
		}
	}
	b.ReportMetric(float64(seeded), "fixture_blocks")
}

// BenchmarkIndexBuildingTime benchmarks the time to build indexes for new blocks
func BenchmarkIndexBuildingTime(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Open the immutable database with real Cardano preview testnet data
	immDb, err := immutable.New("../database/immutable/testdata")
	if err != nil {
		b.Fatal(err)
	}

	// Get a few real blocks to process for index building
	originPoint := ocommon.NewPoint(0, nil) // Start from genesis
	iterator, err := immDb.BlocksFromPoint(originPoint)
	if err != nil {
		b.Fatal(err)
	}
	defer iterator.Close()

	// Get the first 5 blocks for benchmarking
	var realBlocks []*immutable.Block
	for i := range 5 {
		block, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			if i == 0 {
				b.Skip("No blocks available in testdata")
			}
			break
		}
		realBlocks = append(realBlocks, block)
	}

	if len(realBlocks) == 0 {
		b.Skip("No blocks available for benchmarking")
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark actual index building for real blocks
	for i := 0; b.Loop(); i++ {
		block := realBlocks[i%len(realBlocks)]

		// Decode block
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			// Skip problematic blocks in benchmark
			continue
		}

		// Build block index (this is the primary index building operation)
		blockModel := models.Block{
			ID:       uint64(i + 1), // Simple incrementing ID for benchmark
			Slot:     block.Slot,
			Hash:     block.Hash,
			Number:   uint64(i + 1),
			Type:     uint(ledgerBlock.Type()),
			PrevHash: ledgerBlock.PrevHash().Bytes(),
			Cbor:     ledgerBlock.Cbor(),
		}

		// Store block (this builds the primary block index)
		if err := db.BlockCreate(blockModel, nil); err != nil {
			// Skip on error for benchmark (e.g., duplicate key)
			continue
		}
	}
}

// BenchmarkRealBlockReading benchmarks reading real blocks from Cardano testnet data
func BenchmarkRealBlockReading(b *testing.B) {
	// Open the immutable database with real Cardano preview testnet data
	immDb, err := immutable.New("../database/immutable/testdata")
	if err != nil {
		b.Fatal(err)
	}

	// Get the tip to know the range of available blocks
	tip, err := immDb.GetTip()
	if err != nil {
		b.Fatal(err)
	}
	if tip == nil {
		b.Skip("No blocks available in test database")
	}

	// Five blocks near the tip. GetBlock matches on the full hash, so each
	// point must carry the block's own hash; the five slots below the tip
	// hold no block at all, since the fixture's blocks are 20 slots apart.
	const nearTipSlots = 1000
	startSlot := uint64(0)
	if tip.Slot > nearTipSlots {
		startSlot = tip.Slot - nearTipSlots
	}
	testPoints := fixturePointsFrom(b, immDb, startSlot, 5)

	// Reset timer after setup
	b.ResetTimer()

	for i := 0; b.Loop(); i++ {
		point := testPoints[i%len(testPoints)]
		block, err := immDb.GetBlock(point)
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			b.Fatalf("fixture block at slot %d not found", point.Slot)
		}
	}
}

// BenchmarkRealBlockProcessing benchmarks end-to-end processing of real Cardano blocks
func BenchmarkRealBlockProcessing(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Open the immutable database with real Cardano preview testnet data
	immDb, err := immutable.New("../database/immutable/testdata")
	if err != nil {
		b.Fatal(err)
	}

	// Get a few real blocks to process (use BlocksFromPoint iterator)
	originPoint := ocommon.NewPoint(0, nil) // Start from genesis
	iterator, err := immDb.BlocksFromPoint(originPoint)
	if err != nil {
		b.Fatal(err)
	}
	defer iterator.Close()

	// Get the first 5 blocks
	var realBlocks []*immutable.Block
	for i := range 5 {
		block, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			b.Fatalf("Not enough blocks in database, only got %d", i)
		}
		realBlocks = append(realBlocks, block)
	}
	// b.Logf("Successfully loaded %d real blocks", len(realBlocks))

	if len(realBlocks) == 0 {
		b.Skip("No blocks available for benchmarking")
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark storing real blocks in database
	for i := 0; b.Loop(); i++ {
		block := realBlocks[i%len(realBlocks)]

		// Debug: check block data
		if block == nil {
			b.Fatal("block is nil")
		}
		if len(block.Cbor) == 0 {
			b.Fatal("block.Cbor is empty")
		}

		// Convert immutable block to ledger block
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatalf("NewBlockFromCbor failed: %v", err)
		}

		// Debug: check if ledgerBlock is nil
		if ledgerBlock == nil {
			b.Fatal("ledgerBlock is nil")
		}

		// Store block directly in database (simplified version of chain.AddBlock)
		point := ocommon.NewPoint(block.Slot, block.Hash)
		blockModel := models.Block{
			ID:       uint64(i + 1), // Simple incrementing ID for benchmark
			Slot:     point.Slot,
			Hash:     point.Hash,
			Number:   0, // Placeholder - will fix after debugging
			Type:     uint(ledgerBlock.Type()),
			PrevHash: ledgerBlock.PrevHash().Bytes(),
			Cbor:     ledgerBlock.Cbor(),
		}

		// Store in database
		if err := db.BlockCreate(blockModel, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRealDataQueries benchmarks database queries against real Cardano data
func BenchmarkRealDataQueries(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Open the immutable database with real Cardano preview testnet data
	immDb, err := immutable.New("../database/immutable/testdata")
	if err != nil {
		b.Fatal(err)
	}

	// Seed database with real blocks (first 100 blocks for realistic data)
	originPoint := ocommon.NewPoint(0, nil)
	iterator, err := immDb.BlocksFromPoint(originPoint)
	if err != nil {
		b.Fatal(err)
	}
	defer iterator.Close()

	// Load and store 100 real blocks
	for i := range 100 {
		block, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			break // End of data
		}

		// Convert and store block
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatal(err)
		}

		blockModel := models.Block{
			ID:       uint64(i + 1),
			Slot:     block.Slot,
			Hash:     block.Hash,
			Number:   0,
			Type:     uint(ledgerBlock.Type()),
			PrevHash: ledgerBlock.PrevHash().Bytes(),
			Cbor:     ledgerBlock.Cbor(),
		}

		if err := db.BlockCreate(blockModel, nil); err != nil {
			b.Fatal(err)
		}
	}

	// Reset timer after seeding database
	b.ResetTimer()

	// Benchmark block retrieval queries against real data
	for i := 0; b.Loop(); i++ {
		// Query for a random block ID (1-100)
		blockID := uint64((i % 100) + 1)
		_, err := db.BlockByIndex(blockID, nil)
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			b.Fatal(err)
		}
	}
}

// BenchmarkChainSyncFromGenesis benchmarks processing blocks from genesis using real immutable testdata
func BenchmarkChainSyncFromGenesis(b *testing.B) {
	// Set up in-memory database
	config := &database.Config{
		DataDir: "", // in-memory
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Open immutable database with real testdata
	immDb, err := immutable.New("../database/immutable/testdata")
	if err != nil {
		b.Fatal(err)
	}

	// Start from genesis (origin point)
	genesisPoint := ocommon.NewPointOrigin()

	// Reset timer after setup
	b.ResetTimer()

	// Process blocks sequentially (simulate chain sync)
	// Each benchmark iteration processes up to 100 blocks
	blocksProcessed := 0
	for b.Loop() {
		// Create iterator for each benchmark iteration
		iterator, err := immDb.BlocksFromPoint(genesisPoint)
		if err != nil {
			b.Fatal(err)
		}

		blocksProcessed = 0
		for blocksProcessed < 100 {
			block, err := iterator.Next()
			if err != nil {
				b.Fatal(err)
			}
			if block == nil {
				// End of chain
				break
			}

			// Decode block to ensure it's valid
			ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
			if err != nil {
				// Skip problematic blocks
				continue
			}

			// Store block in database (minimal processing)
			blockModel := models.Block{
				ID:       block.Slot, // Use slot as ID
				Slot:     block.Slot,
				Hash:     block.Hash,
				Number:   uint64(blocksProcessed),
				Type:     uint(ledgerBlock.Type()),
				PrevHash: ledgerBlock.PrevHash().Bytes(),
				Cbor:     ledgerBlock.Cbor(),
			}

			if err := db.BlockCreate(blockModel, nil); err != nil {
				// Skip if block already exists or other error
				continue
			}

			blocksProcessed++
		}
		iterator.Close() // Close iterator after each iteration
	}

	// Report metrics
	b.ReportMetric(float64(blocksProcessed), "blocks_processed")
}

// BenchmarkTransactionValidation benchmarks transaction validation using real transactions from testnet data
func BenchmarkTransactionValidation(b *testing.B) {
	// Open immutable database with real testnet data
	immDb, err := immutable.New("../database/immutable/testdata")
	if err != nil {
		b.Fatal(err)
	}

	// Set up ledger state for validation
	config := &database.Config{
		DataDir: "", // in-memory
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Create chain manager
	chainManager, err := chain.NewManager(context.Background(), db, nil)
	if err != nil {
		b.Fatal(err)
	}

	// Create ledger state for validation
	ledgerCfg := LedgerStateConfig{
		Database:     db,
		ChainManager: chainManager,
		UtxoSet:      OpenLiveSetForTest(b, db),
	}
	ledgerState, err := NewLedgerState(ledgerCfg)
	if err != nil {
		b.Fatal(err)
	}

	// Find blocks with transactions
	originPoint := ocommon.NewPoint(0, nil)
	iterator, err := immDb.BlocksFromPoint(originPoint)
	if err != nil {
		b.Fatal(err)
	}
	defer iterator.Close()

	var sampleTxs []lcommon.Transaction
	txCount := 0

	// Collect up to 10 sample transactions from real blocks
	for txCount < 10 {
		block, err := iterator.Next()
		if err != nil {
			break
		}
		if block == nil {
			break
		}

		// Decode block
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Logf("Could not parse block: %v", err)
			continue
		}

		// Extract transactions from block
		blockTxs := ledgerBlock.Transactions()
		for _, tx := range blockTxs {
			if txCount >= 10 {
				break
			}
			sampleTxs = append(sampleTxs, tx)
			txCount++
		}

		if txCount >= 10 {
			break
		}
	}

	if len(sampleTxs) == 0 {
		b.Skip("No transactions found in test data")
	}

	// Reset timer after setup
	b.ResetTimer()

	// Benchmark transaction validation
	for i := 0; b.Loop(); i++ {
		tx := sampleTxs[i%len(sampleTxs)]

		// Validate transaction (this will test UTxO validation and any other rules)
		err := ledgerState.ValidateTx(tx)
		if err != nil {
			// For benchmark purposes, we expect some validation failures due to missing UTxO context
			// This is still useful for measuring validation performance
			_ = err // Ignore error for benchmark
		}
	}
}

// BenchmarkBlockProcessingThroughput measures blocks/second processing throughput
// using real Cardano testnet data in a continuous processing loop
func BenchmarkBlockProcessingThroughput(b *testing.B) {
	seedModels, blocks := loadBlockProcessingFixture(b)
	ledgerState, teardown := newIterationBlockProcessingBenchmarkLedgerState(
		b,
		seedModels,
	)
	b.Cleanup(func() { _ = teardown() })

	b.Logf("Loaded %d blocks for throughput testing", len(blocks))

	b.ResetTimer()

	processedBlocks := 0
	blockIdx := 0
	for i := 0; b.Loop(); i++ {
		if blockIdx == len(blocks) {
			b.StopTimer()
			if err := teardown(); err != nil {
				b.Fatal(err)
			}
			ledgerState, teardown = newIterationBlockProcessingBenchmarkLedgerState(
				b,
				seedModels,
			)
			blockIdx = 0
			b.StartTimer()
		}
		block := blocks[blockIdx]
		blockIdx++

		// Convert to ledger block
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatalf("NewBlockFromCbor failed: %v", err)
		}

		// Live blockfetch uses a blob-only txn for chain insertion.
		txn := ledgerState.Database().BlobTxn(true)

		// Add block to chain (this includes transaction validation and state updates)
		if err := ledgerState.Chain().AddBlock(context.Background(), ledgerBlock, txn); err != nil {
			_ = txn.Rollback()
			b.Fatalf("AddBlock failed: %v", err)
		}

		// Commit transaction to finalize DB resources for this iteration
		if err := txn.Commit(); err != nil {
			_ = txn.Rollback()
			b.Fatalf("Failed to commit transaction: %v", err)
		}

		processedBlocks++
	}

	// Report blocks per second
	b.ReportMetric(float64(processedBlocks)/b.Elapsed().Seconds(), "blocks/sec")
}

// BenchmarkBlockfetchNearTipThroughput measures the live blockfetch handler
// when we are effectively at tip, so each received block is flushed
// immediately instead of waiting for a multi-block commit batch.
func BenchmarkBlockfetchNearTipThroughput(b *testing.B) {
	seedModels, blocks := loadBlockProcessingFixture(b)
	ledgerState, teardown := newIterationBlockProcessingBenchmarkLedgerState(
		b,
		seedModels,
	)
	b.Cleanup(func() { _ = teardown() })

	b.Logf("Loaded %d blocks for near-tip blockfetch testing", len(blocks))

	b.ResetTimer()

	processedBlocks := 0
	blockIdx := 0
	for i := 0; b.Loop(); i++ {
		if blockIdx == len(blocks) {
			b.StopTimer()
			if err := teardown(); err != nil {
				b.Fatal(err)
			}
			ledgerState, teardown = newIterationBlockProcessingBenchmarkLedgerState(
				b,
				seedModels,
			)
			blockIdx = 0
			b.StartTimer()
		}
		block := blocks[blockIdx]
		blockIdx++

		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatalf("NewBlockFromCbor failed: %v", err)
		}
		evt := BlockfetchEvent{
			Block: ledgerBlock,
			Point: ocommon.NewPoint(block.Slot, block.Hash),
			Type:  block.Type,
		}

		if err := handleEventBlockfetchBlockDeferred(ledgerState, evt, nil); err != nil {
			b.Fatalf("handleEventBlockfetchBlock failed: %v", err)
		}
		// Flush after each block to simulate near-tip behavior where
		// blocks are committed individually rather than batched.
		if err := ledgerState.flushPendingBlockfetchBlocksDeferred(nil); err != nil {
			b.Fatalf("flushPendingBlockfetchBlocks failed: %v", err)
		}

		processedBlocks++
	}

	b.ReportMetric(float64(processedBlocks)/b.Elapsed().Seconds(), "blocks/sec")
}

// BenchmarkBlockfetchNearTipThroughputPredecoded measures the live
// blockfetch near-tip path with block decoding removed from the timed region.
func BenchmarkBlockfetchNearTipThroughputPredecoded(b *testing.B) {
	b.Run("tracing=off", benchmarkBlockfetchNearTipThroughputPredecoded)
	b.Run("tracing=unsampled", func(b *testing.B) {
		testutil.InstallUnsampledTracing(b)
		benchmarkBlockfetchNearTipThroughputPredecoded(b)
	})
}

func benchmarkBlockfetchNearTipThroughputPredecoded(b *testing.B) {
	seedModels, rawBlocks := loadBlockProcessingFixture(b)
	blocks := make([]ledger.Block, 0, len(rawBlocks))
	points := make([]ocommon.Point, 0, len(rawBlocks))
	for _, block := range rawBlocks {
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatalf("predecode block: %v", err)
		}
		blocks = append(blocks, ledgerBlock)
		points = append(points, ocommon.NewPoint(block.Slot, block.Hash))
	}

	ledgerState, teardown := newIterationBlockProcessingBenchmarkLedgerState(
		b,
		seedModels,
	)
	b.Cleanup(func() { _ = teardown() })
	// A pass that leaves the chain tip where it started has nothing to reset.
	// Rebuilding then only adds untimed setup, which b.N growth multiplies.
	seedBlockNumber := ledgerState.Chain().Tip().BlockNumber

	b.Logf(
		"Loaded %d predecoded blocks for near-tip blockfetch testing",
		len(blocks),
	)

	b.ResetTimer()

	processedBlocks := 0
	blockIdx := 0
	for i := 0; b.Loop(); i++ {
		if blockIdx == len(blocks) &&
			ledgerState.Chain().Tip().BlockNumber == seedBlockNumber {
			blockIdx = 0
		}
		if blockIdx == len(blocks) {
			b.StopTimer()
			if err := teardown(); err != nil {
				b.Fatal(err)
			}
			ledgerState, teardown = newIterationBlockProcessingBenchmarkLedgerState(
				b,
				seedModels,
			)
			blockIdx = 0
			b.StartTimer()
		}
		evt := BlockfetchEvent{
			Block: blocks[blockIdx],
			Point: points[blockIdx],
			Type:  uint(blocks[blockIdx].Type()),
		}
		blockIdx++

		if err := handleEventBlockfetchBlockDeferred(ledgerState, evt, nil); err != nil {
			b.Fatalf("handleEventBlockfetchBlock failed: %v", err)
		}
		if err := ledgerState.flushPendingBlockfetchBlocksDeferred(nil); err != nil {
			b.Fatalf("flushPendingBlockfetchBlocks failed: %v", err)
		}

		processedBlocks++
	}

	b.ReportMetric(float64(processedBlocks)/b.Elapsed().Seconds(), "blocks/sec")
}

// BenchmarkBlockfetchNearTipFlushOnlyPredecoded isolates the one-block near-tip
// flush path after blockfetch has already validated and queued the block.
func BenchmarkBlockfetchNearTipFlushOnlyPredecoded(b *testing.B) {
	seedModels, rawBlocks := loadBlockProcessingFixture(b)
	blocks := make([]ledger.Block, 0, len(rawBlocks))
	points := make([]ocommon.Point, 0, len(rawBlocks))
	for _, block := range rawBlocks {
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatalf("predecode block: %v", err)
		}
		blocks = append(blocks, ledgerBlock)
		points = append(points, ocommon.NewPoint(block.Slot, block.Hash))
	}

	ledgerState, teardown := newIterationBlockProcessingBenchmarkLedgerState(
		b,
		seedModels,
	)
	b.Cleanup(func() { _ = teardown() })

	b.Logf(
		"Loaded %d predecoded blocks for near-tip flush-only testing",
		len(blocks),
	)

	b.ResetTimer()

	processedBlocks := 0
	blockIdx := 0
	for i := 0; b.Loop(); i++ {
		if blockIdx == len(blocks) {
			b.StopTimer()
			if err := teardown(); err != nil {
				b.Fatal(err)
			}
			ledgerState, teardown = newIterationBlockProcessingBenchmarkLedgerState(
				b,
				seedModels,
			)
			blockIdx = 0
			b.StartTimer()
		}
		ledgerState.pendingBlockfetchEvents = append(
			ledgerState.pendingBlockfetchEvents[:0],
			pendingBlockfetchEvent{BlockfetchEvent: BlockfetchEvent{
				Block: blocks[blockIdx],
				Point: points[blockIdx],
				Type:  uint(blocks[blockIdx].Type()),
			}},
		)
		blockIdx++

		if err := ledgerState.flushPendingBlockfetchBlocksDeferred(nil); err != nil {
			b.Fatalf("flushPendingBlockfetchBlocks failed: %v", err)
		}

		processedBlocks++
	}

	b.ReportMetric(float64(processedBlocks)/b.Elapsed().Seconds(), "blocks/sec")
}

// BenchmarkBlockfetchNearTipQueuedHeaderPredecoded measures the near-tip
// blockfetch path when the matching header has already been queued, which is
// the common live-sync case before full block arrival.
func BenchmarkBlockfetchNearTipQueuedHeaderPredecoded(b *testing.B) {
	seedModels, rawBlocks := loadBlockProcessingFixture(b)
	blocks := make([]ledger.Block, 0, len(rawBlocks))
	points := make([]ocommon.Point, 0, len(rawBlocks))
	for _, block := range rawBlocks {
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatalf("predecode block: %v", err)
		}
		blocks = append(blocks, ledgerBlock)
		points = append(points, ocommon.NewPoint(block.Slot, block.Hash))
	}

	ledgerState, teardown := newIterationBlockProcessingBenchmarkLedgerState(
		b,
		seedModels,
	)
	b.Cleanup(func() { _ = teardown() })

	b.Logf(
		"Loaded %d predecoded blocks for queued-header near-tip testing",
		len(blocks),
	)

	b.ResetTimer()

	processedBlocks := 0
	blockIdx := 0
	for i := 0; b.Loop(); i++ {
		if blockIdx == len(blocks) {
			b.StopTimer()
			if err := teardown(); err != nil {
				b.Fatal(err)
			}
			ledgerState, teardown = newIterationBlockProcessingBenchmarkLedgerState(
				b,
				seedModels,
			)
			blockIdx = 0
			b.StartTimer()
		}
		block := blocks[blockIdx]
		point := points[blockIdx]
		blockIdx++

		if err := ledgerState.chain.AddBlockHeader(context.Background(), block.Header()); err != nil {
			b.Fatalf("AddBlockHeader failed: %v", err)
		}

		evt := BlockfetchEvent{
			Block: block,
			Point: point,
			Type:  uint(block.Type()),
		}

		if err := handleEventBlockfetchBlockDeferred(ledgerState, evt, nil); err != nil {
			b.Fatalf("handleEventBlockfetchBlock failed: %v", err)
		}
		if err := ledgerState.flushPendingBlockfetchBlocksDeferred(nil); err != nil {
			b.Fatalf("flushPendingBlockfetchBlocks failed: %v", err)
		}

		processedBlocks++
	}

	b.ReportMetric(float64(processedBlocks)/b.Elapsed().Seconds(), "blocks/sec")
}

// BenchmarkVerifyBlockHeader isolates the cryptographic header
// verification path used by blockfetch near tip.
func BenchmarkVerifyBlockHeader(b *testing.B) {
	b.Run("tracing=off", benchmarkVerifyBlockHeader)
	b.Run("tracing=unsampled", func(b *testing.B) {
		testutil.InstallUnsampledTracing(b)
		benchmarkVerifyBlockHeader(b)
	})
}

func benchmarkVerifyBlockHeader(b *testing.B) {
	const blockCount = 32

	testBlocks := make([]*testBlockResult, 0, blockCount)
	for i := range blockCount {
		var seed [32]byte
		seed[0] = byte(i + 1)
		testBlocks = append(testBlocks, createTestBlock(b, seed, 0, tamperNone))
	}

	epoch := models.Epoch{
		EpochId:       0,
		StartSlot:     0,
		LengthInSlots: 1000,
		Nonce:         slices.Clone(testBlocks[0].epochNonce),
	}
	epochNonceHex := hex.EncodeToString(testBlocks[0].epochNonce)

	b.Run("direct", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; b.Loop(); i++ {
			if err := verifyBlockHeaderHex(
				testBlocks[i%len(testBlocks)].block,
				epochNonceHex,
				testBlocks[0].slotsPerKesPeriod,
				testMaxKESEvolutions,
			); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ledger_state", func(b *testing.B) {
		ledgerState := &LedgerState{
			epochCache: []models.Epoch{epoch},
			currentEpoch: models.Epoch{
				EpochId:       epoch.EpochId,
				StartSlot:     epoch.StartSlot,
				LengthInSlots: epoch.LengthInSlots,
				Nonce:         slices.Clone(epoch.Nonce),
			},
			config: LedgerStateConfig{
				CardanoNodeConfig: newTestShelleyGenesisCfg(b),
				Logger:            benchmarkDiscardLogger,
			},
			epochNonceHexCache: make(map[uint64]epochNonceHexCacheEntry),
		}
		// The epoch cache is read through the published consensus snapshot,
		// not the raw field, so it must be published before use even for
		// this single-threaded literal construction.
		ledgerState.publishSnapshotsLocked()

		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; b.Loop(); i++ {
			// verifyBlockHeaderStatelessCryptoWithCache isolates the cryptographic
			// path this benchmark measures. Keep epoch cache advancement
			// disabled because it also requires ls.db, which this literal
			// LedgerState intentionally does not provide. Likewise,
			// verifyBlockHeaderCryptoWithEpochAdvance runs the stateful checks, which
			// looks up the pool's registered VRF key and stake snapshot
			// through ls.db.
			if _, _, err := ledgerState.verifyBlockHeaderStatelessCryptoWithCache(
				b.Context(),
				testBlocks[i%len(testBlocks)].block,
				false,
			); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkBlockfetchVerifiedHeaderDispatch measures the near-tip blockfetch
// handler when the fetched block matches a header that chainsync already
// verified and queued. This is the common BP path where duplicate VRF/KES
// verification should be avoidable.
func BenchmarkBlockfetchVerifiedHeaderDispatch(b *testing.B) {
	testBlock := createTestBlock(b, [32]byte{0x42}, 0, tamperNone)

	db, err := dbtest.NewDatabaseWithOptions(b, dbtest.Options{
		Config: &database.Config{
			DataDir: "",
			Logger:  benchmarkDiscardLogger,
		},
		// Serve mode selects the compact-block-metadata storage path this
		// near-tip dispatch benchmark is meant to measure.
		RunMode: "serve",
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = dbtest.CloseDatabase(db) })

	chainManager, err := chain.NewManager(context.Background(), db, nil)
	if err != nil {
		b.Fatal(err)
	}
	ledgerState, err := NewLedgerState(LedgerStateConfig{
		Database:           db,
		UtxoSet:            OpenLiveSetForTest(b, db),
		ChainManager:       chainManager,
		CardanoNodeConfig:  newTestShelleyGenesisCfg(b),
		ValidateHistorical: true,
		Logger:             benchmarkDiscardLogger,
	})
	if err != nil {
		b.Fatal(err)
	}
	epoch := models.Epoch{
		EpochId:       0,
		StartSlot:     0,
		LengthInSlots: 1000,
		Nonce:         slices.Clone(testBlock.epochNonce),
	}
	ledgerState.currentEpoch = epoch
	ledgerState.epochCache = []models.Epoch{epoch}
	ledgerState.publishSnapshotsLocked()

	if err := ledgerState.chain.AddBlockHeader(context.Background(), testBlock.block.Header()); err != nil {
		b.Fatalf("seed header queue: %v", err)
	}

	evt := BlockfetchEvent{
		Block: testBlock.block,
		Point: ocommon.NewPoint(
			testBlock.block.SlotNumber(),
			testBlock.block.Header().Hash().Bytes(),
		),
		Type: uint(testBlock.block.Type()),
	}
	if testBlock.block.Header().SlotNumber() != evt.Point.Slot ||
		!slices.Equal(testBlock.block.Header().Hash().Bytes(), evt.Point.Hash) {
		b.Fatal("seeded header does not match benchmark block point")
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		if err := handleEventBlockfetchBlockDeferred(ledgerState, evt, nil); err != nil {
			b.Fatal(err)
		}
		ledgerState.pendingBlockfetchEvents = ledgerState.pendingBlockfetchEvents[:0]
	}
}

// BenchmarkBlockProcessingThroughputPredecoded measures block-processing
// throughput with block CBOR decoding removed from the timed region.
func BenchmarkBlockProcessingThroughputPredecoded(b *testing.B) {
	b.Run("tracing=off", benchmarkBlockProcessingThroughputPredecoded)
	b.Run("tracing=unsampled", func(b *testing.B) {
		testutil.InstallUnsampledTracing(b)
		benchmarkBlockProcessingThroughputPredecoded(b)
	})
}

func benchmarkBlockProcessingThroughputPredecoded(b *testing.B) {
	seedModels, rawBlocks := loadBlockProcessingFixture(b)
	blocks := make([]ledger.Block, 0, len(rawBlocks))
	for _, block := range rawBlocks {
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			b.Fatalf("predecode block: %v", err)
		}
		blocks = append(blocks, ledgerBlock)
	}

	ledgerState, teardown := newIterationBlockProcessingBenchmarkLedgerState(
		b,
		seedModels,
	)
	b.Cleanup(func() { _ = teardown() })

	b.Logf("Loaded %d predecoded blocks for throughput testing", len(blocks))

	b.ResetTimer()

	processedBlocks := 0
	blockIdx := 0
	for i := 0; b.Loop(); i++ {
		if blockIdx == len(blocks) {
			b.StopTimer()
			if err := teardown(); err != nil {
				b.Fatal(err)
			}
			ledgerState, teardown = newIterationBlockProcessingBenchmarkLedgerState(
				b,
				seedModels,
			)
			blockIdx = 0
			b.StartTimer()
		}
		block := blocks[blockIdx]
		blockIdx++
		txn := ledgerState.Database().BlobTxn(true)

		if err := ledgerState.Chain().AddBlock(context.Background(), block, txn); err != nil {
			_ = txn.Rollback()
			b.Fatalf("AddBlock failed: %v", err)
		}
		if err := txn.Commit(); err != nil {
			_ = txn.Rollback()
			b.Fatalf("Failed to commit transaction: %v", err)
		}

		processedBlocks++
	}

	b.ReportMetric(float64(processedBlocks)/b.Elapsed().Seconds(), "blocks/sec")
}

// BenchmarkBlockBatchProcessingThroughput measures batched block-processing
// throughput using Chain.AddBlocks, which matches the normal immutable-load
// path more closely than per-block AddBlock.
func BenchmarkBlockBatchProcessingThroughput(b *testing.B) {
	seedModels, batchBlocks, _, batchSize := loadBatchProcessingFixture(b)

	b.ResetTimer()

	processedBlocks := 0
	for b.Loop() {
		b.StopTimer()
		ledgerState, teardown := newIterationBatchBenchmarkLedgerState(
			b, seedModels,
		)
		b.StartTimer()
		if err := ledgerState.Chain().AddBlocks(context.Background(), batchBlocks); err != nil {
			_ = teardown()
			b.Fatal(err)
		}
		b.StopTimer()
		if err := teardown(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		processedBlocks += batchSize
	}

	b.ReportMetric(float64(processedBlocks)/b.Elapsed().Seconds(), "blocks/sec")
}

// BenchmarkRawBlockBatchProcessingThroughput measures batched header-only
// processing throughput using Chain.AddRawBlocks, matching the optimized
// load path used during immutable imports.
func BenchmarkRawBlockBatchProcessingThroughput(b *testing.B) {
	seedModels, _, rawBlocks, batchSize := loadBatchProcessingFixture(b)

	b.ResetTimer()

	processedBlocks := 0
	for b.Loop() {
		b.StopTimer()
		ledgerState, teardown := newIterationBatchBenchmarkLedgerState(
			b, seedModels,
		)
		b.StartTimer()
		if err := ledgerState.Chain().AddRawBlocks(context.Background(), rawBlocks); err != nil {
			_ = teardown()
			b.Fatal(err)
		}
		b.StopTimer()
		if err := teardown(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		processedBlocks += batchSize
	}

	b.ReportMetric(float64(processedBlocks)/b.Elapsed().Seconds(), "blocks/sec")
}

func loadBatchProcessingFixture(
	b *testing.B,
) ([]models.Block, []ledger.Block, []chain.RawBlock, int) {
	b.Helper()

	immDb := openImmutableTestDB(b)
	iterator, err := immDb.BlocksFromPoint(ocommon.NewPoint(0, nil))
	if err != nil {
		b.Fatal(err)
	}
	defer iterator.Close()

	const seedCount = 5
	const batchSize = 50

	seedModels := make([]models.Block, 0, seedCount)
	for len(seedModels) < seedCount {
		block, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			b.Skip("insufficient blocks available for batch benchmark seed")
		}
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			continue
		}
		seedModels = append(seedModels, models.Block{
			ID:       uint64(len(seedModels) + 1),
			Slot:     block.Slot,
			Hash:     slices.Clone(block.Hash),
			Number:   ledgerBlock.BlockNumber(),
			Type:     uint(ledgerBlock.Type()),
			PrevHash: ledgerBlock.PrevHash().Bytes(),
			Cbor:     slices.Clone(block.Cbor),
		})
	}

	batchBlocks := make([]ledger.Block, 0, batchSize)
	rawBlocks := make([]chain.RawBlock, 0, batchSize)
	for len(batchBlocks) < batchSize {
		block, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			b.Skip("insufficient blocks available for batch benchmark")
		}
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			continue
		}
		batchBlocks = append(batchBlocks, ledgerBlock)
		rawBlocks = append(rawBlocks, chain.RawBlock{
			Slot:        ledgerBlock.SlotNumber(),
			Hash:        slices.Clone(block.Hash),
			BlockNumber: ledgerBlock.BlockNumber(),
			Type:        uint(block.Type),
			PrevHash:    ledgerBlock.PrevHash().Bytes(),
			Cbor:        slices.Clone(block.Cbor),
		})
	}

	return seedModels, batchBlocks, rawBlocks, batchSize
}

// blockNumberFollowsParent mirrors chain.blockNumberContiguous, which is
// unexported: a block number must be exactly parent+1, except a Byron-era
// epoch boundary block which legitimately repeats its parent's number.
func blockNumberFollowsParent(
	eraId uint8,
	blockNumber, parentNumber uint64,
) bool {
	if blockNumber == parentNumber+1 {
		return true
	}
	return eraId == byron.EraIdByron && blockNumber == parentNumber
}

func loadBlockProcessingFixture(
	b testing.TB,
) ([]models.Block, []*immutable.Block) {
	b.Helper()

	immDb := openImmutableTestDB(b)
	iterator, err := immDb.BlocksFromPoint(ocommon.NewPoint(0, nil))
	if err != nil {
		b.Fatal(err)
	}
	defer iterator.Close()

	const seedCount = 5
	const blockCount = blockProcessingBenchmarkFixtureBlockCount

	var prevHash []byte
	var prevNumber uint64
	var havePrev bool

	seedModels := make([]models.Block, 0, seedCount)
	for len(seedModels) < seedCount {
		block, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			b.Skip(
				"insufficient blocks available for throughput benchmark seed",
			)
		}
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			continue
		}
		blockNumber := ledgerBlock.BlockNumber()
		prevHashBytes := ledgerBlock.PrevHash().Bytes()
		if havePrev {
			if !bytes.Equal(prevHashBytes, prevHash) {
				b.Fatalf(
					"seed block %x has prev hash %x that does not match parent hash %x",
					block.Hash,
					prevHashBytes,
					prevHash,
				)
			}
			if !blockNumberFollowsParent(
				ledgerBlock.Era().Id,
				blockNumber,
				prevNumber,
			) {
				b.Fatalf(
					"seed block %x claims block number %d that is not contiguous with parent %d",
					block.Hash,
					blockNumber,
					prevNumber,
				)
			}
		}
		seedModels = append(seedModels, models.Block{
			ID:       uint64(len(seedModels) + 1),
			Slot:     block.Slot,
			Hash:     slices.Clone(block.Hash),
			Number:   blockNumber,
			Type:     uint(ledgerBlock.Type()),
			PrevHash: prevHashBytes,
			Cbor:     slices.Clone(block.Cbor),
		})
		prevHash = slices.Clone(block.Hash)
		prevNumber = blockNumber
		havePrev = true
	}

	blocks := make([]*immutable.Block, 0, blockCount)
	for len(blocks) < blockCount {
		block, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if block == nil {
			b.Skip("insufficient blocks available for throughput benchmark")
		}
		ledgerBlock, err := ledger.NewBlockFromCbor(block.Type, block.Cbor)
		if err != nil {
			continue
		}
		blockNumber := ledgerBlock.BlockNumber()
		prevHashBytes := ledgerBlock.PrevHash().Bytes()
		if !bytes.Equal(prevHashBytes, prevHash) {
			b.Fatalf(
				"timed block %x has prev hash %x that does not match parent hash %x",
				block.Hash,
				prevHashBytes,
				prevHash,
			)
		}
		if !blockNumberFollowsParent(
			ledgerBlock.Era().Id,
			blockNumber,
			prevNumber,
		) {
			b.Fatalf(
				"timed block %x claims block number %d that is not contiguous with parent %d",
				block.Hash,
				blockNumber,
				prevNumber,
			)
		}
		tmpBlock := &immutable.Block{
			Slot: block.Slot,
			Type: block.Type,
			Cbor: slices.Clone(block.Cbor),
			Hash: slices.Clone(block.Hash),
		}
		blocks = append(blocks, tmpBlock)
		prevHash = slices.Clone(block.Hash)
		prevNumber = blockNumber
	}

	return seedModels, blocks
}

func newBatchBenchmarkLedgerState(
	b *testing.B,
	seedModels []models.Block,
) (*database.Database, *LedgerState) {
	b.Helper()

	return openBatchBenchmarkLedgerState(
		b, seedModels,
		func(db *database.Database) UtxoSetWriter {
			return OpenLiveSetForTest(b, db)
		},
	)
}

// newIterationBatchBenchmarkLedgerState is newBatchBenchmarkLedgerState for a
// benchmark that builds a fresh ledger every iteration. The ledger's
// resources belong to a benchmarkScope that the returned teardown releases,
// because the untimed setup lets b.N grow without bound.
func newIterationBatchBenchmarkLedgerState(
	b *testing.B,
	seedModels []models.Block,
) (*LedgerState, func() error) {
	b.Helper()

	scope := newBenchmarkScope(b)
	_, ledgerState := openBatchBenchmarkLedgerState(
		scope, seedModels,
		func(db *database.Database) UtxoSetWriter {
			return OpenLiveSetForTest(scope, db)
		},
	)
	return ledgerState, scope.release
}

func openBatchBenchmarkLedgerState(
	b testing.TB,
	seedModels []models.Block,
	openSet func(*database.Database) UtxoSetWriter,
) (*database.Database, *LedgerState) {
	b.Helper()

	db, err := dbtest.NewDatabase(b, &database.Config{DataDir: ""})
	if err != nil {
		b.Fatal(err)
	}
	for _, blockModel := range seedModels {
		tmpModel := blockModel
		if err := db.BlockCreate(tmpModel, nil); err != nil {
			_ = dbtest.CloseDatabase(db)
			b.Fatalf("seed batch benchmark block: %v", err)
		}
	}
	chainManager, err := chain.NewManager(context.Background(), db, nil)
	if err != nil {
		_ = dbtest.CloseDatabase(db)
		b.Fatal(err)
	}
	ledgerState, err := NewLedgerState(LedgerStateConfig{
		Database:     db,
		UtxoSet:      openSet(db),
		ChainManager: chainManager,
	})
	if err != nil {
		_ = dbtest.CloseDatabase(db)
		b.Fatal(err)
	}
	return db, ledgerState
}

func newBlockProcessingBenchmarkLedgerState(
	b testing.TB,
	seedModels []models.Block,
) (*database.Database, *LedgerState) {
	b.Helper()

	return openBlockProcessingBenchmarkLedgerState(
		b, seedModels,
		func(db *database.Database) UtxoSetWriter {
			return OpenLiveSetForTest(b, db)
		},
	)
}

// newIterationBlockProcessingBenchmarkLedgerState is
// newBlockProcessingBenchmarkLedgerState for a benchmark that rebuilds its
// ledger inside the b.Loop body. The ledger's resources belong to a
// benchmarkScope that the returned teardown releases, because a cheap
// iteration lets b.N grow without bound. Calling teardown again does nothing.
func newIterationBlockProcessingBenchmarkLedgerState(
	b *testing.B,
	seedModels []models.Block,
) (*LedgerState, func() error) {
	b.Helper()

	scope := newBenchmarkScope(b)
	_, ledgerState := openBlockProcessingBenchmarkLedgerState(
		scope, seedModels,
		func(db *database.Database) UtxoSetWriter {
			return OpenLiveSetForTest(scope, db)
		},
	)
	return ledgerState, scope.release
}

func openBlockProcessingBenchmarkLedgerState(
	b testing.TB,
	seedModels []models.Block,
	openSet func(*database.Database) UtxoSetWriter,
) (*database.Database, *LedgerState) {
	b.Helper()

	db, err := dbtest.NewDatabaseWithOptions(b, dbtest.Options{
		Config: &database.Config{
			DataDir: "",
			Logger:  benchmarkDiscardLogger,
		},
		// Serve mode selects the compact-block-metadata storage path used by
		// the block-processing benchmarks that build on this ledger state.
		RunMode: "serve",
	})
	if err != nil {
		b.Fatal(err)
	}
	for _, blockModel := range seedModels {
		tmpModel := blockModel
		if err := db.BlockCreate(tmpModel, nil); err != nil {
			_ = dbtest.CloseDatabase(db)
			b.Fatalf("seed block processing benchmark block: %v", err)
		}
	}
	chainManager, err := chain.NewManager(context.Background(), db, nil)
	if err != nil {
		_ = dbtest.CloseDatabase(db)
		b.Fatal(err)
	}
	ledgerState, err := NewLedgerState(LedgerStateConfig{
		Database:     db,
		UtxoSet:      openSet(db),
		ChainManager: chainManager,
	})
	if err != nil {
		_ = dbtest.CloseDatabase(db)
		b.Fatal(err)
	}
	return db, ledgerState
}

// BenchmarkConcurrentQueries measures database performance under concurrent query load
// using real Cardano testnet data - simulates multiple clients querying simultaneously
func BenchmarkConcurrentQueries(b *testing.B) {
	// Set up database with real data
	config := &database.Config{
		DataDir: "", // in-memory
		Role:    database.RoleIndexer,
	}
	db, err := dbtest.NewDatabase(b, config)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(db)

	// Open immutable database
	immDb := openImmutableTestDB(b)

	// Seed the first ten fixture blocks. Requesting ten consecutive slots
	// instead would resolve onto one block, because the fixture's blocks are
	// 20 slots apart.
	seeded := seedBlocksAtPoints(
		b,
		db,
		immDb,
		fixturePointsFrom(b, immDb, 0, 10),
	)
	if seeded != 10 {
		b.Fatalf("seeded %d blocks; concurrent query benchmark requires 10", seeded)
	}
	seededUtxos, addresses := seedFixtureUtxos(b, db, immDb, 0, 100, 256)
	addressRows, err := db.UtxosByAddress(context.Background(),
		addresses[:1], 0, nil,
	)
	if err != nil || len(addressRows) == 0 {
		b.Fatalf("preflight address query returned %d rows: %v", len(addressRows), err)
	}
	refRow, err := db.UtxoByRef(context.Background(),
		seededUtxos[0].TxId,
		seededUtxos[0].OutputIdx,
		nil,
	)
	if err != nil || refRow == nil {
		b.Fatalf("preflight UTxO reference query returned %v: %v", refRow, err)
	}
	blockRow, err := db.BlockByIndex(database.BlockInitialIndex, nil)
	if err != nil || len(blockRow.Hash) == 0 {
		b.Fatalf("preflight block query returned %v: %v", blockRow, err)
	}

	// Define different types of queries to run concurrently
	queryTypes := []string{
		"utxo_address",
		"utxo_ref",
		"block_retrieval",
	}

	// Number of concurrent workers
	numWorkers := 10

	// Set parallelism for concurrent execution
	b.SetParallelism(numWorkers)

	// Reset timer after setup
	b.ResetTimer()
	b.ReportMetric(float64(seeded), "fixture_blocks")
	b.ReportMetric(float64(len(seededUtxos)), "utxos")

	// Run benchmark with concurrent queries
	queryErrors := make(chan error, 1)
	recordQueryError := func(err error) {
		select {
		case queryErrors <- err:
		default:
		}
	}
	b.RunParallel(func(pb *testing.PB) {
		workerID := 0
		for pb.Next() {
			queryType := queryTypes[workerID%len(queryTypes)]

			switch queryType {
			case "utxo_address":
				res, err := db.UtxosByAddress(context.Background(),
					[]ledger.Address{addresses[workerID%len(addresses)]},
					0,
					nil,
				)
				if err != nil || len(res) == 0 {
					recordQueryError(
						fmt.Errorf("address query returned %d rows: %v", len(res), err),
					)
					return
				}

			case "utxo_ref":
				ref := seededUtxos[workerID%len(seededUtxos)]
				res, err := db.UtxoByRef(context.Background(), ref.TxId, ref.OutputIdx, nil)
				if err != nil || res == nil {
					recordQueryError(
						fmt.Errorf("reference query returned %v: %v", res, err),
					)
					return
				}

			case "block_retrieval":
				index := database.BlockInitialIndex + uint64(workerID%seeded)
				res, err := db.BlockByIndex(index, nil)
				if err != nil || len(res.Hash) == 0 {
					recordQueryError(
						fmt.Errorf("block query returned %v: %v", res, err),
					)
					return
				}
			}

			workerID++
		}
	})
	select {
	case err := <-queryErrors:
		b.Fatal(err)
	default:
	}

	// Report queries per second
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "queries/sec")
}

type storageModeBenchmarkBlock struct {
	block        ledger.Block
	point        ocommon.Point
	model        models.Block
	offsets      *database.BlockIngestionResult
	transactions []storageModeBenchmarkTx
	txCount      int
}

type storageModeBenchmarkTx struct {
	tx           lcommon.Transaction
	updateEpoch  uint64
	paramUpdates map[lcommon.Blake2b224]lcommon.ProtocolParameterUpdate
	certDeposits map[int]uint64
}

type storageModeBenchmarkFixture struct {
	seedBlocks    []storageModeBenchmarkBlock
	measureBlocks []storageModeBenchmarkBlock
}

func storageModeBenchmarkCanIngestBlock(
	db *database.Database,
	block storageModeBenchmarkBlock,
) (bool, error) {
	for _, tx := range block.block.Transactions() {
		skipInputs := func(inputs []lcommon.TransactionInput) bool {
			for _, input := range inputs {
				if input.Id().
					String() ==
					storageModeBenchmarkSkippedInputHash &&
					input.Index() == storageModeBenchmarkSkippedInputIndex {
					return true
				}
			}
			return false
		}

		if skipInputs(tx.Inputs()) ||
			skipInputs(tx.Collateral()) ||
			skipInputs(tx.ReferenceInputs()) ||
			skipInputs(tx.Consumed()) {
			return false, nil
		}

		checkInputs := func(
			inputs []lcommon.TransactionInput,
			includeSpent bool,
		) (bool, error) {
			for _, input := range inputs {
				var err error
				if includeSpent {
					_, err = db.UtxoByRefIncludingSpent(context.Background(),
						input.Id().Bytes(),
						input.Index(),
						nil,
					)
				} else {
					_, err = db.UtxoByRef(context.Background(), input.Id().Bytes(), input.Index(), nil)
				}
				if err == nil {
					continue
				}
				if errors.Is(err, database.ErrUtxoNotFound) {
					return false, nil
				}
				return false, err
			}
			return true, nil
		}

		ok, err := checkInputs(tx.Inputs(), false)
		if !ok || err != nil {
			return ok, err
		}
		ok, err = checkInputs(tx.Collateral(), false)
		if !ok || err != nil {
			return ok, err
		}
		ok, err = checkInputs(tx.ReferenceInputs(), false)
		if !ok || err != nil {
			return ok, err
		}
		ok, err = checkInputs(tx.Consumed(), true)
		if !ok || err != nil {
			return ok, err
		}
	}
	return true, nil
}

func loadStorageModeBenchmarkFixture(
	b *testing.B,
	maxBlocks int,
	seedTargetTxs int,
	measureTargetTxs int,
) storageModeBenchmarkFixture {
	b.Helper()

	immDb := openImmutableTestDB(b)
	iterator, err := immDb.BlocksFromPoint(
		ocommon.NewPoint(storageModeBenchmarkStartSlot, nil),
	)
	if err != nil {
		b.Fatal(err)
	}
	defer iterator.Close()

	ret := storageModeBenchmarkFixture{
		seedBlocks:    make([]storageModeBenchmarkBlock, 0, maxBlocks),
		measureBlocks: make([]storageModeBenchmarkBlock, 0, maxBlocks),
	}
	fixtureDb, err := newStorageModeBenchmarkDatabase(b, types.StorageModeCore)
	if err != nil {
		b.Fatal(err)
	}
	defer dbtest.CloseDatabase(fixtureDb)
	seededTxs := 0
	measuredTxs := 0
	for len(ret.seedBlocks)+len(ret.measureBlocks) < maxBlocks &&
		measuredTxs < measureTargetTxs {
		immBlock, err := iterator.Next()
		if err != nil {
			b.Fatal(err)
		}
		if immBlock == nil {
			break
		}

		ledgerBlock, err := ledger.NewBlockFromCbor(
			immBlock.Type,
			immBlock.Cbor,
		)
		if err != nil {
			continue
		}
		point := ocommon.NewPoint(immBlock.Slot, immBlock.Hash)
		indexer := database.NewBlockIndexer(point.Slot, point.Hash)
		offsets, err := indexer.ComputeOffsets(immBlock.Cbor, ledgerBlock)
		if err != nil {
			b.Fatalf("compute offsets for slot %d: %v", point.Slot, err)
		}

		txs := ledgerBlock.Transactions()
		txCount := len(txs)
		if txCount == 0 {
			continue
		}
		benchmarkTxs := make([]storageModeBenchmarkTx, 0, txCount)
		for _, tx := range txs {
			updateEpoch, paramUpdates := tx.ProtocolParameterUpdates()
			certs := tx.Certificates()
			var certDeposits map[int]uint64
			if len(certs) > 0 {
				certDeposits = make(map[int]uint64, len(certs))
				for i := range certs {
					certDeposits[i] = 0
				}
			}
			benchmarkTxs = append(benchmarkTxs, storageModeBenchmarkTx{
				tx:           tx,
				updateEpoch:  updateEpoch,
				paramUpdates: paramUpdates,
				certDeposits: certDeposits,
			})
		}
		blockData := storageModeBenchmarkBlock{
			block: ledgerBlock,
			point: point,
			model: models.Block{
				ID: uint64(
					len(ret.seedBlocks) + len(ret.measureBlocks) + 1,
				),
				Slot:     point.Slot,
				Hash:     point.Hash,
				Number:   ledgerBlock.BlockNumber(),
				Type:     uint(ledgerBlock.Type()),
				PrevHash: ledgerBlock.PrevHash().Bytes(),
				Cbor:     ledgerBlock.Cbor(),
			},
			offsets:      offsets,
			transactions: benchmarkTxs,
			txCount:      txCount,
		}

		if seededTxs < seedTargetTxs {
			ret.seedBlocks = append(ret.seedBlocks, blockData)
			seededTxs += txCount
			if _, err := ingestStorageModeBenchmarkBlocks(
				fixtureDb,
				[]storageModeBenchmarkBlock{blockData},
			); err != nil {
				b.Fatalf(
					"seed storage mode fixture block at slot %d: %v",
					point.Slot,
					err,
				)
			}
			continue
		}
		ok, err := storageModeBenchmarkCanIngestBlock(fixtureDb, blockData)
		if err != nil {
			b.Fatalf(
				"preflight storage mode fixture block at slot %d: %v",
				point.Slot,
				err,
			)
		}
		if !ok {
			continue
		}
		ret.measureBlocks = append(ret.measureBlocks, blockData)
		measuredTxs += txCount
		if _, err := ingestStorageModeBenchmarkBlocks(
			fixtureDb,
			[]storageModeBenchmarkBlock{blockData},
		); err != nil {
			b.Fatalf(
				"ingest storage mode fixture block at slot %d: %v",
				point.Slot,
				err,
			)
		}
	}
	if len(ret.measureBlocks) == 0 {
		b.Skip("no blocks available for storage mode benchmark")
	}
	return ret
}

// benchmarkScope owns the cleanups and temp directories that test helpers
// register on it. The testing package keeps a benchmark's own cleanups and
// temp directories until the benchmark ends, so a helper run once per
// iteration takes a scope instead and releases it each iteration. A failure
// reported through the scope releases it before the benchmark stops.
type benchmarkScope struct {
	testing.TB
	cleanups []func()
	dirs     []string
}

func newBenchmarkScope(b testing.TB) *benchmarkScope {
	b.Helper()
	return &benchmarkScope{TB: b}
}

func (s *benchmarkScope) Cleanup(f func()) {
	s.cleanups = append(s.cleanups, f)
}

func (s *benchmarkScope) TempDir() string {
	s.Helper()
	dir, err := os.MkdirTemp("", "dingo-benchmark-")
	if err != nil {
		s.Fatalf("create benchmark temp dir: %v", err)
	}
	s.dirs = append(s.dirs, dir)
	return dir
}

func (s *benchmarkScope) FailNow() {
	_ = s.release()
	s.TB.FailNow()
}

func (s *benchmarkScope) Fatal(args ...any) {
	s.Helper()
	s.Log(args...)
	s.FailNow()
}

func (s *benchmarkScope) Fatalf(format string, args ...any) {
	s.Helper()
	s.Logf(format, args...)
	s.FailNow()
}

// release runs the registered cleanups in reverse order, then removes the
// temp directories. Calling it again does nothing.
func (s *benchmarkScope) release() error {
	cleanups, dirs := s.cleanups, s.dirs
	s.cleanups, s.dirs = nil, nil
	for _, cleanup := range slices.Backward(cleanups) {
		cleanup()
	}
	var err error
	for _, dir := range dirs {
		err = errors.Join(err, os.RemoveAll(dir))
	}
	return err
}

// newStorageModeBenchmarkDatabase opens an in-memory indexer-role database for
// the storage-mode benchmarks. The fixture is ingested in one transaction, so
// the blob store needs a memtable larger than dbtest's bounded test default,
// which caps a single transaction near 2 MiB.
func newStorageModeBenchmarkDatabase(
	b testing.TB,
	mode string,
) (*database.Database, error) {
	b.Helper()
	return dbtest.NewDatabaseWithOptions(b, dbtest.Options{
		Config: &database.Config{
			DataDir:     "",
			Role:        database.RoleIndexer,
			Logger:      benchmarkDiscardLogger,
			StorageMode: mode,
		},
		Blob: dbtest.StorageProvider{
			Config: map[string]any{
				"memTableSize": uint64(storageModeBenchmarkMemTableSize),
			},
		},
	})
}

func ingestStorageModeBenchmarkBlocks(
	db *database.Database,
	blocks []storageModeBenchmarkBlock,
) (int, error) {
	txn := db.Transaction(context.Background(), true)
	defer txn.Rollback() //nolint:errcheck

	totalTxs := 0
	for _, blockData := range blocks {
		if err := db.BlockCreate(blockData.model, txn); err != nil {
			return totalTxs, fmt.Errorf(
				"BlockCreate slot %d: %w", blockData.point.Slot, err,
			)
		}
		for txIdx, txData := range blockData.transactions {
			if err := db.SetTransaction(context.Background(),
				txData.tx,
				blockData.point,
				uint32(txIdx),
				txData.updateEpoch,
				txData.paramUpdates,
				txData.certDeposits,
				blockData.offsets,
				txn, 0,
			); err != nil {
				return totalTxs, fmt.Errorf(
					"SetTransaction slot %d tx %d: %w",
					blockData.point.Slot, txIdx, err,
				)
			}
			totalTxs++
		}
	}

	if err := txn.Commit(); err != nil {
		return totalTxs, fmt.Errorf(
			"Commit after %d txs: %w", totalTxs, err,
		)
	}
	return totalTxs, nil
}

// BenchmarkStorageModeIngest compares real block ingestion in core and api
// storage modes using the same block batch and offset computation path.
func BenchmarkStorageModeIngest(b *testing.B) {
	fixture := loadStorageModeBenchmarkFixture(b, 300, 500, 200)
	modeNames := []string{types.StorageModeCore, types.StorageModeAPI}

	for _, mode := range modeNames {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()

			totalBlocks := 0
			totalTxs := 0
			for b.Loop() {
				b.StopTimer()
				scope := newBenchmarkScope(b)
				db, err := newStorageModeBenchmarkDatabase(scope, mode)
				if err != nil {
					scope.Fatal(err)
				}
				if _, err := ingestStorageModeBenchmarkBlocks(
					db,
					fixture.seedBlocks,
				); err != nil {
					scope.Fatalf("seed storage mode benchmark blocks: %v", err)
				}

				b.StartTimer()
				txCount, err := ingestStorageModeBenchmarkBlocks(
					db,
					fixture.measureBlocks,
				)

				b.StopTimer()
				closeErr := errors.Join(
					dbtest.CloseDatabase(db),
					scope.release(),
				)
				if err != nil {
					b.Fatal(err)
				}
				if closeErr != nil {
					b.Fatal(closeErr)
				}
				b.StartTimer()

				totalBlocks += len(fixture.measureBlocks)
				totalTxs += txCount
			}

			b.ReportMetric(
				float64(totalBlocks)/b.Elapsed().Seconds(),
				"blocks_ingested/sec",
			)
			b.ReportMetric(
				float64(totalTxs)/b.Elapsed().Seconds(),
				"txs_ingested/sec",
			)
		})
	}
}

// BenchmarkStorageModeIngestSteadyState isolates ingest cost from DB-open and
// initial seeding overhead by reusing a single database per sub-benchmark and
// resetting state between iterations with a transaction rollback.
func BenchmarkStorageModeIngestSteadyState(b *testing.B) {
	fixture := loadStorageModeBenchmarkFixture(b, 300, 500, 200)
	modeNames := []string{types.StorageModeCore, types.StorageModeAPI}

	for _, mode := range modeNames {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()

			db, err := newStorageModeBenchmarkDatabase(b, mode)
			if err != nil {
				b.Fatal(err)
			}
			defer dbtest.CloseDatabase(db)

			if _, err := ingestStorageModeBenchmarkBlocks(db, fixture.seedBlocks); err != nil {
				b.Fatalf(
					"seed steady-state storage mode benchmark blocks: %v",
					err,
				)
			}

			totalBlocks := 0
			totalTxs := 0
			for b.Loop() {
				txn := db.Transaction(context.Background(), true)
				if txn == nil {
					b.Fatal("nil transaction")
				}

				txCount := 0
				for _, blockData := range fixture.measureBlocks {
					if err := db.BlockCreate(blockData.model, txn); err != nil {
						_ = txn.Rollback()
						b.Fatal(err)
					}
					for txIdx, txData := range blockData.transactions {
						if err := db.SetTransaction(context.Background(),
							txData.tx,
							blockData.point,
							uint32(txIdx),
							txData.updateEpoch,
							txData.paramUpdates,
							txData.certDeposits,
							blockData.offsets,
							txn, 0,
						); err != nil {
							_ = txn.Rollback()
							b.Fatal(err)
						}
						txCount++
					}
				}
				b.StopTimer()
				if err := txn.Rollback(); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				totalBlocks += len(fixture.measureBlocks)
				totalTxs += txCount
			}

			b.ReportMetric(
				float64(totalBlocks)/b.Elapsed().Seconds(),
				"blocks_ingested/sec",
			)
			b.ReportMetric(
				float64(totalTxs)/b.Elapsed().Seconds(),
				"txs_ingested/sec",
			)
		})
	}
}

// epochBoundaryBenchPartialPrecompute commits the first half of the round's
// pool chunks and stops, as a restart between two chunks would.
func epochBoundaryBenchPartialPrecompute(
	b *testing.B,
	f *epochBoundaryBenchFixture,
) {
	epochBoundaryBenchPartialPrecomputeT(b, f)
}

// epochBoundaryBenchShape is the row-count shape of a synthetic mainnet-like
// ledger. The defaults follow the mainnet 655->656 boundary: 1,309,350
// delegators across 2,676 pools and 1,053 DReps.
type epochBoundaryBenchShape struct {
	pools             int
	delegators        int
	dreps             int
	utxosPerDelegator int
	proposals         int
	drepVotes         int
	spoVotes          int
	ccMembers         int
}

func epochBoundaryBenchShapeFromEnv(tb testing.TB) epochBoundaryBenchShape {
	tb.Helper()
	shape := epochBoundaryBenchShape{
		pools:             2_676,
		delegators:        1_309_350,
		dreps:             1_053,
		utxosPerDelegator: 2,
		proposals:         40,
		drepVotes:         400,
		spoVotes:          300,
		ccMembers:         7,
	}
	envInt := func(name string, dst *int) {
		raw := os.Getenv(name)
		if raw == "" {
			return
		}
		v, err := strconv.Atoi(raw)
		require.NoError(tb, err, name)
		*dst = v
	}
	envInt("DINGO_BENCH_POOLS", &shape.pools)
	envInt("DINGO_BENCH_DELEGATORS", &shape.delegators)
	envInt("DINGO_BENCH_DREPS", &shape.dreps)
	envInt("DINGO_BENCH_UTXOS_PER_DELEGATOR", &shape.utxosPerDelegator)
	envInt("DINGO_BENCH_PROPOSALS", &shape.proposals)
	return shape
}

func reportEpochBoundaryPhases(
	b *testing.B,
	label string,
	body, commit time.Duration,
	phases []epochBoundaryPhase,
) {
	b.Helper()
	sorted := append([]epochBoundaryPhase(nil), phases...)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].duration > sorted[j].duration
	})
	var sb strings.Builder
	fmt.Fprintf(
		&sb, "%s: whole boundary %.3fs (body %.3fs, commit %.3fs)",
		label, (body + commit).Seconds(), body.Seconds(), commit.Seconds(),
	)
	for _, phase := range sorted {
		fmt.Fprintf(&sb, "; %s %.3fs", phase.name, phase.duration.Seconds())
	}
	b.Log(sb.String())
	b.ReportMetric((body + commit).Seconds(), "boundary_s")
	for _, phase := range phases {
		b.ReportMetric(phase.duration.Seconds(), phase.name+"_s")
	}
}

// BenchmarkEpochBoundaryMainnetShape measures the whole epoch boundary --
// every phase of processEpochRollover plus its commit -- on a mainnet-shaped
// ledger, with the reward precompute complete, partial and missing. Run it
// with -benchtime=1x: each sub-benchmark seeds its own database, which takes
// longer than the boundary it measures. DINGO_BENCH_DELEGATORS and
// DINGO_BENCH_POOLS scale the shape down for a quick run.
func BenchmarkEpochBoundaryMainnetShape(b *testing.B) {
	shape := epochBoundaryBenchShapeFromEnv(b)
	for _, state := range []string{"complete", "partial", "missing"} {
		b.Run("precompute="+state, func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				f := newEpochBoundaryBenchFixture(
					b, shape, os.Getenv("DINGO_BENCH_TEMPLATE_DIR"),
				)
				precomputeStart := time.Now()
				switch state {
				case "complete":
					require.NoError(
						b,
						f.ls.precomputeStakeRewardsAfterEpochTransition(
							epochBoundaryBenchPrecomputeEvent(),
						),
					)
				case "partial":
					epochBoundaryBenchPartialPrecompute(b, f)
				}
				b.Logf(
					"precompute (%s, off the apply path): %.3fs",
					state, time.Since(precomputeStart).Seconds(),
				)
				b.StartTimer()
				body, commit, phases := f.rollover(b)
				b.StopTimer()
				reportEpochBoundaryPhases(
					b, "precompute="+state, body, commit, phases,
				)
				completion := time.Now()
				f.ls.waitEpochBoundaryBenchBackground()
				b.Logf(
					"background completion after the boundary: %.3fs",
					time.Since(completion).Seconds(),
				)
			}
		})
	}
}

func benchmarkTipSnapshotReaders(b *testing.B, ledgerState *LedgerState) {
	b.Helper()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = ledgerState.Tip()
			_ = ledgerState.GetCurrentPParams()
			_ = ledgerState.CurrentEpoch()
			_ = ledgerState.IsAtTip()
		}
	})
}

// BenchmarkTipSnapshotReadOnly is the baseline: readers only, no concurrent
// writer. Run with -cpu=1,4,8,16 to see the scaling curve.
func BenchmarkTipSnapshotReadOnly(b *testing.B) {
	db, ledgerState := newBatchBenchmarkLedgerState(b, nil)
	defer dbtest.CloseDatabase(db)

	benchmarkTipSnapshotReaders(b, ledgerState)
}

// BenchmarkTipSnapshotReadUnderWriter adds a background writer that
// continuously republishes the consensus/tip snapshots (the same
// publishSnapshotsLocked call a real per-block writer makes), while readers
// run concurrently. Run with -cpu=1,4,8,16 to see the scaling curve; per
// regression, an implementation using a plain RWMutex here would
// degrade sharply at higher core counts, while the atomic.Pointer
// implementation should stay close to BenchmarkTipSnapshotReadOnly.
//
// The writer runs as fast as possible (deliberately more aggressive than a
// real per-block cadence) so a reintroduced lock's contention shows up
// clearly rather than being diluted by a realistic, much lower write rate.
func BenchmarkTipSnapshotReadUnderWriter(b *testing.B) {
	db, ledgerState := newBatchBenchmarkLedgerState(b, nil)
	defer dbtest.CloseDatabase(db)

	done := make(chan struct{})
	writerStopped := make(chan struct{})
	go func() {
		defer close(writerStopped)
		for {
			select {
			case <-done:
				return
			default:
				ledgerState.Lock()
				ledgerState.publishSnapshotsLocked()
				ledgerState.Unlock()
			}
		}
	}()
	defer func() {
		close(done)
		<-writerStopped
	}()

	benchmarkTipSnapshotReaders(b, ledgerState)
}
