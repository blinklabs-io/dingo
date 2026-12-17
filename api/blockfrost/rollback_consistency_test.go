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
	"database/sql"
	"encoding/hex"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/btcsuite/btcd/btcutil/bech32"
	"github.com/stretchr/testify/require"
)

// resolveBoundInOwnTxn resolves one range bound in a read transaction opened
// for it alone.
func (a *NodeAdapter) resolveBoundInOwnTxn(
	ctx context.Context,
	pos *BlockRangePosition,
	lower bool,
) (*models.AddressTransactionPosition, bool, error) {
	txn, _, err := database.NewReadSnapshotContext(ctx, a.db())
	if err != nil {
		return nil, false, err
	}
	defer txn.Release()
	return a.resolveBlockRangeBound(ctx, txn, pos, lower)
}

// afterFirstBlockRead runs hook once, after the first block body read it
// observes. Range bound resolution ends with such a read, so the hook runs
// between resolving the bounds and querying the rows.
type afterFirstBlockRead struct {
	blob.BlobStore
	once sync.Once
	hook func()
}

func (s *afterFirstBlockRead) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	cbor, metadata, err := s.BlobStore.GetBlock(txn, slot, hash)
	s.once.Do(s.hook)
	return cbor, metadata, err
}

// TestAddressTransactionsRangeHoldsOneChainStateAcrossRollback pins that the
// block-range bounds and the transaction rows of one request come from the
// same chain state. The transaction sits in the requested block on the
// original chain; a rollback and replacement then moves it to a later slot.
// Bounds resolved before that and rows read after it would omit it.
func TestAddressTransactionsRangeHoldsOneChainStateAcrossRollback(
	t *testing.T,
) {
	t.Parallel()

	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("mainnet"),
	)
	require.NoError(t, err)
	adapter, raw, db := newDBBackedAdapter(t, nodeConfig)
	payment := bytes.Repeat([]byte{0x31}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkMainnet,
		payment,
		nil,
	)
	require.NoError(t, err)

	const (
		blockHeight = 3
		blockSlot   = 30
		movedSlot   = 31
	)
	blockHash, txHash := fill32(0x43), fill32(0x53)
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash: blockHash, Slot: blockSlot, Number: blockHeight,
		ID:   blockHeight + database.BlockInitialIndex,
		Type: 0, Cbor: []byte{blockHeight},
	}, nil))
	tx := &models.Transaction{
		Hash: txHash, BlockHash: blockHash, Slot: 0,
		BlockIndex: 0, Valid: true,
		Outputs: []models.Utxo{{
			TxId: txHash, OutputIdx: 0, PaymentKey: payment,
			AddedSlot: blockSlot, Amount: types.Uint64(1_000_000),
		}},
	}
	insertAdapterTransaction(t, raw, tx)
	storePointerOutputCbor(t, db, txHash, 0, addr, 1_000_000)
	_, err = raw.Exec(`
INSERT INTO utxo_address (utxo_id, address, tx_id)
SELECT id, ?, tx_id FROM utxo WHERE tx_id = ? AND output_idx = 0`,
		[]byte(addr.String()), tx.ID)
	require.NoError(t, err)
	_, err = raw.Exec(`
INSERT INTO address_transaction (
    payment_key, payment_script, staking_key, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, FALSE, NULL, 0, ?, ?, 0)`, payment, tx.ID, blockSlot)
	require.NoError(t, err)
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(blockSlot, blockHash),
		BlockNumber: blockHeight,
	})

	db.SetBlobStore(&afterFirstBlockRead{
		BlobStore: db.Blob(),
		hook: func() {
			_, hookErr := raw.Exec(
				`UPDATE address_transaction SET slot = ?`, movedSlot,
			)
			require.NoError(t, hookErr)
		},
	})

	rows, total, err := adapter.AddressTransactions(
		context.Background(),
		addr.String(),
		TransactionRangeParams{
			Pagination: PaginationParams{
				Count: 10, Page: 1, Order: PaginationOrderAsc,
			},
			To: &BlockRangePosition{Block: blockHeight},
		},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total, "bounds and rows must share one chain state")
	require.Len(t, rows, 1)
}

// TestAddressTransactionsRangeFailsWhenARollbackOverlapsTheRead pins that a
// block-range listing whose reads overlapped a rollback is not served: on a
// block store without snapshot reads the bounds and the rows can come from
// different chains. The rollback begins and finishes between the first block
// read and the end of the request.
func TestAddressTransactionsRangeFailsWhenARollbackOverlapsTheRead(
	t *testing.T,
) {
	t.Parallel()

	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("mainnet"),
	)
	require.NoError(t, err)
	adapter, _, db := newDBBackedAdapter(t, nodeConfig)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkMainnet,
		bytes.Repeat([]byte{0x31}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	const blockHeight, blockSlot = 3, 30
	blockHash := fill32(0x43)
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash: blockHash, Slot: blockSlot, Number: blockHeight,
		ID:   blockHeight + database.BlockInitialIndex,
		Type: 0, Cbor: []byte{blockHeight},
	}, nil))
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(blockSlot, blockHash),
		BlockNumber: blockHeight,
	})

	var rollbacks int
	db.SetBlobStore(&afterFirstBlockRead{
		BlobStore: db.Blob(),
		hook: func() {
			rollbacks++
			db.BeginDestructiveTransition()()
		},
	})

	rows, _, err := adapter.AddressTransactions(
		context.Background(),
		addr.String(),
		TransactionRangeParams{
			Pagination: PaginationParams{
				Count: 10, Page: 1, Order: PaginationOrderAsc,
			},
			To: &BlockRangePosition{Block: blockHeight},
		},
	)
	require.Equal(t, 1, rollbacks, "the rollback must have run in the request")
	require.ErrorIs(t, err, ErrTipBlockUnavailable)
	require.ErrorIs(t, err, database.ErrDestructiveTransition)
	require.Empty(t, rows)
}

// afterBlockTxnOpened runs hook once, right after the first read transaction
// it opens on the block store. A transaction that opens the block store before
// the metadata store runs the hook before its metadata view exists; one that
// opens the metadata store first runs it after.
type afterBlockTxnOpened struct {
	blob.BlobStore
	once  sync.Once
	opens int
	hook  func()
}

func (s *afterBlockTxnOpened) NewTransaction(readWrite bool) types.Txn {
	txn := s.BlobStore.NewTransaction(readWrite)
	s.opens++
	s.once.Do(s.hook)
	return txn
}

// rangeChain is a three-block chain whose last block is the IndexerDB tip.
//
//	1 - 2 - 3
type rangeChain struct {
	adapter *NodeAdapter
	raw     *sql.DB
	db      *database.Database
	// block3 is the hash of block 3.
	block3 []byte
}

const (
	rangeSlot1    = 10
	rangeSlot2    = 20
	rangeSlot3    = 30
	rangeNewSlot3 = 25
)

func createChainBlock(
	t *testing.T,
	adapter *NodeAdapter,
	number uint64,
	slot uint64,
	hash []byte,
	prev []byte,
) {
	t.Helper()
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash: hash, PrevHash: prev, Slot: slot, Number: number,
		ID:   number + database.BlockInitialIndex,
		Type: 0, Cbor: []byte{byte(number)},
	}, nil))
}

func newRangeChain(t *testing.T) *rangeChain {
	t.Helper()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	hash1, hash2, hash3 := fill32(0x41), fill32(0x42), fill32(0x43)
	createChainBlock(t, adapter, 1, rangeSlot1, hash1, nil)
	createChainBlock(t, adapter, 2, rangeSlot2, hash2, hash1)
	createChainBlock(t, adapter, 3, rangeSlot3, hash3, hash2)
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point: ocommon.NewPoint(rangeSlot3, hash3), BlockNumber: 3,
	})
	return &rangeChain{adapter: adapter, raw: raw, db: db, block3: hash3}
}

// rangePath is one Blockfrost listing that filters rows by a block range.
type rangePath struct {
	name string
	// seed stores one row at slot rangeSlot3, in block 3.
	seed func(t *testing.T, f *rangeChain)
	// move moves that row to slot 31 in the IndexerDB.
	move string
	// list returns the total the listing reports for params.
	list func(t *testing.T, f *rangeChain, p TransactionRangeParams) (int, error)
}

var (
	rangeTestPayment = bytes.Repeat([]byte{0x31}, lcommon.AddressHashSize)
	rangeTestStake   = bytes.Repeat([]byte{0x32}, lcommon.AddressHashSize)
	rangeTestPolicy  = bytes.Repeat([]byte{0xd1}, lcommon.AddressHashSize)
)

// seedAddressRow stores a transaction of rangeTestPayment in block 3 and the
// association rows the address listings read.
func seedAddressRow(t *testing.T, f *rangeChain) {
	t.Helper()
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		rangeTestPayment,
		rangeTestStake,
	)
	require.NoError(t, err)
	txHash := fill32(0x53)
	tx := &models.Transaction{
		Hash: txHash, BlockHash: f.block3, Slot: 0,
		BlockIndex: 0, Valid: true,
		Outputs: []models.Utxo{{
			TxId: txHash, OutputIdx: 0, PaymentKey: rangeTestPayment,
			StakingKey: rangeTestStake,
			AddedSlot:  rangeSlot3, Amount: types.Uint64(1_000_000),
		}},
	}
	insertAdapterTransaction(t, f.raw, tx)
	storePointerOutputCbor(t, f.db, txHash, 0, addr, 1_000_000)
	_, err = f.raw.Exec(`
INSERT INTO utxo_address (utxo_id, address, tx_id)
SELECT id, ?, tx_id FROM utxo WHERE tx_id = ? AND output_idx = 0`,
		[]byte(addr.String()), tx.ID)
	require.NoError(t, err)
	_, err = f.raw.Exec(`
INSERT INTO address_transaction (
    payment_key, payment_script, staking_key, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, FALSE, ?, 0, ?, ?, 0)`,
		rangeTestPayment, rangeTestStake, tx.ID, rangeSlot3)
	require.NoError(t, err)
}

func rangeTestAddress(t *testing.T) string {
	t.Helper()
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		rangeTestPayment,
		rangeTestStake,
	)
	require.NoError(t, err)
	return addr.String()
}

func rangeTestPaymentCredential(t *testing.T) string {
	t.Helper()
	conv, err := bech32.ConvertBits(rangeTestPayment, 8, 5, true)
	require.NoError(t, err)
	cred, err := bech32.Encode("addr_vkh", conv)
	require.NoError(t, err)
	return cred
}

func rangePaths() []rangePath {
	assetTx := fill32(0x61)
	return []rangePath{
		{
			name: "exact address",
			seed: seedAddressRow,
			move: `UPDATE address_transaction SET slot = 31`,
			list: func(t *testing.T, f *rangeChain, p TransactionRangeParams) (int, error) {
				_, total, err := f.adapter.AddressTransactions(
					t.Context(), rangeTestAddress(t), p,
				)
				return total, err
			},
		},
		{
			name: "payment credential",
			seed: seedAddressRow,
			move: `UPDATE address_transaction SET slot = 31`,
			list: func(t *testing.T, f *rangeChain, p TransactionRangeParams) (int, error) {
				_, total, err := f.adapter.AddressTransactions(
					t.Context(), rangeTestPaymentCredential(t), p,
				)
				return total, err
			},
		},
		{
			name: "account transactions",
			seed: seedAddressRow,
			move: `UPDATE address_transaction SET slot = 31`,
			list: func(t *testing.T, f *rangeChain, p TransactionRangeParams) (int, error) {
				stake := newRewardHistoryStakeAddress(t, rangeTestStake)
				_, total, err := f.adapter.AccountTransactions(
					t.Context(), stake, p,
				)
				return total, err
			},
		},
		{
			name: "asset transactions",
			seed: func(t *testing.T, f *rangeChain) {
				insertAdapterTransaction(t, f.raw, &models.Transaction{
					Hash: assetTx, BlockHash: f.block3, Slot: rangeSlot3,
					Valid: true,
				})
				seedMintBurn(
					t, f.raw, assetTx, rangeTestPolicy, "T", rangeSlot3, "5",
				)
			},
			move: `UPDATE asset_mint_burn SET slot = 31`,
			list: func(t *testing.T, f *rangeChain, p TransactionRangeParams) (int, error) {
				_, total, err := f.adapter.AssetTransactions(
					t.Context(), hex.EncodeToString(rangeTestPolicy),
					[]byte("T"), p,
				)
				return total, err
			},
		},
		{
			name: "asset utxos",
			seed: func(t *testing.T, f *rangeChain) {
				addr, _, _ := testKeyAddress(t, 0xe2, 0)
				tx := &models.Transaction{
					Hash: assetTx, BlockHash: f.block3, Slot: rangeSlot3,
					Valid: true,
				}
				insertAdapterTransaction(t, f.raw, tx)
				insertAdapterUtxo(t, f.raw, &models.Utxo{
					TransactionID: &tx.ID, TxId: tx.Hash, OutputIdx: 0,
					PaymentKey: addr.PaymentKeyHash().Bytes(),
					AddedSlot:  rangeSlot3,
					Amount:     types.Uint64(1_000_000),
					Assets: []models.Asset{{
						PolicyId: rangeTestPolicy, Name: []byte("T"),
						Amount: 3,
					}},
				})
				storePointerOutputCbor(t, f.db, tx.Hash, 0, addr, 1_000_000)
			},
			move: `UPDATE utxo SET added_slot = 31, created_slot = 31`,
			list: func(t *testing.T, f *rangeChain, p TransactionRangeParams) (int, error) {
				_, total, err := f.adapter.AssetUTXOs(
					t.Context(), hex.EncodeToString(rangeTestPolicy),
					[]byte("T"), p,
				)
				return total, err
			},
		},
	}
}

func rangeUpTo(block uint64) TransactionRangeParams {
	return TransactionRangeParams{
		Pagination: PaginationParams{
			Count: 10, Page: 1, Order: PaginationOrderAsc,
		},
		To: &BlockRangePosition{Block: block},
	}
}

// TestRangeRowsAndBoundsShareOneSnapshot pins, for every listing, that the
// block store view and the row view of one request are fixed together: a row
// moved after the block store transaction opens is not seen. A transaction
// that opens the block store first and the metadata store second sees it.
func TestRangeRowsAndBoundsShareOneSnapshot(t *testing.T) {
	t.Parallel()

	for _, path := range rangePaths() {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			f := newRangeChain(t)
			path.seed(t, f)
			hooked := &afterBlockTxnOpened{
				BlobStore: f.db.Blob(),
				hook: func() {
					_, err := f.raw.Exec(path.move)
					require.NoError(t, err)
				},
			}
			f.db.SetBlobStore(hooked)
			total, err := path.list(t, f, rangeUpTo(3))
			require.NoError(t, err)
			require.Equal(
				t, 1, total, "the row moved after the snapshot was fixed",
			)
			require.NotZero(t, hooked.opens)
		})
	}
}

// TestRangeBoundsRefuseARolledBackIndexerTip pins, for every listing, that a
// bound is not resolved on the ledger's chain while the IndexerDB tip is a
// block the ledger rolled back. The rollback removes the block as a chain
// rollback does and a new block takes its index ID at a lower slot; a bound
// read from that entry would drop the row stored in the old block 3.
func TestRangeBoundsRefuseARolledBackIndexerTip(t *testing.T) {
	t.Parallel()

	for _, path := range rangePaths() {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			f := newRangeChain(t)
			path.seed(t, f)
			ledgerDB := f.adapter.ledgerState.Database()
			require.NoError(t, ledgerDB.BlockBlobTxn().Do(
				func(txn *database.Txn) error {
					block, err := ledgerDB.BlockByIndex(
						3+database.BlockInitialIndex, txn,
					)
					if err != nil {
						return err
					}
					return database.BlockRetireTxn(txn, block)
				},
			))
			createChainBlock(
				t, f.adapter, 3, rangeNewSlot3, fill32(0x4e), fill32(0x42),
			)
			_, err := path.list(t, f, rangeUpTo(3))
			require.ErrorIs(t, err, models.ErrBlockNotFound)
		})
	}
}
