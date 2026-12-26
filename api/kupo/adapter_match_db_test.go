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

package kupo

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

// historyFixtureSlots seeds two transactions per slot with two outputs each,
// so the stored ordering has ties on slot and on transaction index. Paired with
// historyFixturePageSize the stored result spans more than two pages, and a
// page boundary falls between the outputs of one transaction.
const historyFixtureSlots = 6

// historyFixturePageSize is the page size the fixture adapter runs with: 24
// rows split into pages of 7.
const historyFixturePageSize = 7

var historyFixturePayment = bytes.Repeat([]byte{0x5a}, lcommon.AddressHashSize)

func historyFixtureEnterprise(t *testing.T) lcommon.Address {
	t.Helper()
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		historyFixturePayment,
		nil,
	)
	require.NoError(t, err)
	return addr
}

// newHistoryFixtureAdapter seeds one output per row in stored order and pays
// row i to addrFor(i).
func newHistoryFixtureAdapter(
	t *testing.T,
	addrFor func(row int) lcommon.Address,
) (*NodeAdapter, []string) {
	t.Helper()
	adapter, _, keys := newHistoryFixture(t, addrFor, 0)
	return adapter, keys
}

// newHistoryFixture is newHistoryFixtureAdapter with the metadata read pool
// sized to maxConnections (zero keeps the default) and the IndexerDB exposed.
func newHistoryFixture(
	t *testing.T,
	addrFor func(row int) lcommon.Address,
	maxConnections int,
) (*NodeAdapter, *database.Database, []string) {
	t.Helper()
	return newHistoryFixtureWithOptions(t, addrFor, dbtest.IndexerOptions{
		MaxConnections: maxConnections,
	})
}

// newHistoryFixtureWithOptions is newHistoryFixture with every IndexerDB
// option exposed. Each row carries its address's credential columns and a
// utxo_address row, as an API-mode store writes them.
func newHistoryFixtureWithOptions(
	t *testing.T,
	addrFor func(row int) lcommon.Address,
	opts dbtest.IndexerOptions,
) (*NodeAdapter, *database.Database, []string) {
	t.Helper()
	consensus, err := dbtest.NewDatabase(
		t, &database.Config{DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	db, err := dbtest.NewIndexerDatabase(t, consensus, opts)
	require.NoError(t, err)
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)

	type ref struct {
		txID    []byte
		output  uint32
		encoded []byte
	}
	var refs []ref
	tx, err := raw.Begin()
	require.NoError(t, err)
	txRowID := 0
	noStake := lcommon.NewBlake2b224(nil)
	for slot := 1; slot <= historyFixtureSlots; slot++ {
		for blockIndex := range 2 {
			txRowID++
			// Reverse the hash order against the block index so the
			// transaction id cannot stand in for the transaction index.
			txID := make([]byte, 32)
			binary.BigEndian.PutUint64(txID, uint64(1_000_000-txRowID)) // #nosec G115 -- small fixture index
			blockHash := bytes.Repeat([]byte{byte(slot)}, 32)
			_, err := testutil.ExecTransactionInsert(tx,
				`
INSERT INTO "transaction" (
    id, hash, block_hash, slot, block_index, type, fee, collateral_fee,
    ttl, valid
) VALUES (?, ?, ?, ?, ?, 0, '0', '0', '0', TRUE)`,
				txRowID, txID, blockHash, slot, blockIndex,
			)
			require.NoError(t, err)
			for output := range uint32(2) {
				addr := addrFor(len(refs))
				encoded, err := cbor.Encode(&shelley.ShelleyTransactionOutput{
					OutputAddress: addr,
					OutputAmount:  1_000_000,
				})
				require.NoError(t, err)
				var stakingKey []byte
				var credentialTag uint8
				if stake := addr.StakeKeyHash(); stake != noStake {
					stakingKey = stake.Bytes()
					tag, ok := models.StakeCredentialTagFromAddress(addr)
					require.True(t, ok)
					credentialTag = tag
				}
				result, err := tx.Exec(`
INSERT INTO utxo (
    tx_id, payment_key_id, staking_key_id, credential_tag, added_slot,
    amount, output_idx, payment_script
) VALUES (?, ?, ?, ?, ?, '1000000', ?, ?)`,
					txRowID,
					testutil.CredentialID(t, tx, addr.PaymentKeyHash().Bytes()),
					testutil.CredentialID(t, tx, stakingKey),
					credentialTag, slot, output,
					models.PaymentScriptFromAddress(addr),
				)
				require.NoError(t, err)
				utxoID, err := result.LastInsertId()
				require.NoError(t, err)
				_, err = tx.Exec(`
INSERT INTO address (address) VALUES (?)
ON CONFLICT (address) DO NOTHING`, []byte(addr.String()))
				require.NoError(t, err)
				_, err = tx.Exec(`
INSERT INTO utxo_address (
    utxo_id, address_id, tx_id, output_idx, slot, block_index
) SELECT ?, id, ?, ?, ?, ? FROM address WHERE address = ?`,
					utxoID, txRowID, output, slot, blockIndex,
					[]byte(addr.String()),
				)
				require.NoError(t, err)
				refs = append(
					refs,
					ref{txID: txID, output: output, encoded: encoded},
				)
			}
		}
	}
	testutil.StampUtxoCreatedPositions(t, tx)
	require.NoError(t, tx.Commit())
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		for _, r := range refs {
			if err := db.Blob().SetUtxo(
				txn.Blob(), r.txID, r.output, r.encoded,
			); err != nil {
				return err
			}
		}
		return nil
	}))
	store, err := indexerdb.NewStore(db, db, 0)
	require.NoError(t, err)
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return store.SetTip(indexerdb.Tip{
				Slot:        historyFixtureSlots,
				BlockNumber: historyFixtureSlots,
				Hash:        bytes.Repeat([]byte{0xee}, 32),
			}, txn)
		},
	))

	chainManager, err := chain.NewManager(context.Background(), consensus, nil)
	require.NoError(t, err)
	ls, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database:     consensus,
		UtxoSet:      livesettest.OpenLedgerDB(t, consensus),
		ChainManager: chainManager,
	})
	require.NoError(t, err)
	adapter, err := NewNodeAdapter(ls, store)
	require.NoError(t, err)
	adapter.pageSizeOverride = historyFixturePageSize

	keys := make([]string, len(refs))
	for i, r := range refs {
		keys[i] = fmt.Sprintf("%x#%d", r.txID, r.output)
	}
	return adapter, db, keys
}

// historyRowRecorder records the outputs the metadata store returns from
// history reads, which are the outputs whose CBOR the database then resolves.
type historyRowRecorder struct {
	metadata.MetadataStore
	mu     sync.Mutex
	keys   []string
	limits []int
}

func (r *historyRowRecorder) GetUtxosWithHistory(
	query *models.UtxoHistoryQuery,
	txn types.Txn,
) ([]models.UtxoWithHistory, error) {
	rows, err := r.MetadataStore.GetUtxosWithHistory(query, txn)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.limits = append(r.limits, query.Limit)
	for _, row := range rows {
		r.keys = append(r.keys, fmt.Sprintf("%x#%d", row.TxId, row.OutputIdx))
	}
	return rows, err
}

// take returns and clears the recorded output keys and the Limit of each
// history read.
func (r *historyRowRecorder) take() ([]string, []int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys, limits := r.keys, r.limits
	r.keys, r.limits = nil, nil
	return keys, limits
}

// RebuildAddressTransactionIndex forwards the capability an API-mode database
// requires of its metadata store, which embedding the interface hides.
func (r *historyRowRecorder) RebuildAddressTransactionIndex(
	ctx context.Context,
	rebuild func(context.Context, models.Transaction) ([]models.AddressTransaction, error),
) error {
	return r.MetadataStore.(metadata.AddressTransactionIndexRebuilder).
		RebuildAddressTransactionIndex(ctx, rebuild)
}

// TestExactAddressMatchesReadOnlyThatAddress seeds one address among others
// that share its credentials but serialize differently, or among other Byron
// addresses, which have no credential columns at all. An exact-address match
// must return only that address's outputs, the store must not hand the others
// back for CBOR resolution and decoding, and each read must be bounded by the
// page rather than by a coarse candidate batch.
func TestExactAddressMatchesReadOnlyThatAddress(t *testing.T) {
	t.Parallel()

	stake := bytes.Repeat([]byte{0x6b}, lcommon.AddressHashSize)
	baseAddr := func(network uint8) lcommon.Address {
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyKey, network, historyFixturePayment, stake,
		)
		require.NoError(t, err)
		return addr
	}
	byronAddr := func(value string) lcommon.Address {
		addr, err := lcommon.NewAddress(value)
		require.NoError(t, err)
		return addr
	}
	cases := map[string]func() []lcommon.Address{
		// The base addresses differ only in network id, so every utxo
		// credential column matches; the enterprise address shares their
		// payment key.
		"shelley": func() []lcommon.Address {
			return []lcommon.Address{
				baseAddr(lcommon.AddressNetworkTestnet),
				baseAddr(lcommon.AddressNetworkMainnet),
				historyFixtureEnterprise(t),
			}
		},
		"byron": func() []lcommon.Address {
			return []lcommon.Address{
				byronAddr(
					"Ae2tdPwUPEZDoUnyXuAgqzhkjNXNJeiZ5nqwprg9sArZmRNjySfJ5uz4FjB",
				),
				byronAddr(
					"Ae2tdPwUPEZKQuZh2UndEoTKEakMYHGNjJVYmNZgJk2qqgHouxDsA5oT83n",
				),
			}
		},
	}
	for name, makeAddrs := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testExactAddressMatches(t, makeAddrs())
		})
	}
}

func testExactAddressMatches(t *testing.T, addrs []lcommon.Address) {
	t.Helper()
	recorder := &historyRowRecorder{}
	adapter, db, keys := newHistoryFixtureWithOptions(
		t,
		func(row int) lcommon.Address { return addrs[row%len(addrs)] },
		dbtest.IndexerOptions{
			WrapMetadata: func(
				store metadata.MetadataStore,
			) metadata.MetadataStore {
				recorder.MetadataStore = store
				return recorder
			},
		},
	)
	indexed, err := db.ExactAddressIndexComplete(nil)
	require.NoError(t, err)
	require.True(t, indexed)

	for target, addr := range addrs {
		var want []string
		for row, key := range keys {
			if row%len(addrs) == target {
				want = append(want, key)
			}
		}
		// More than one storage page, so the cursor crosses page bounds.
		require.Greater(t, len(want), historyFixturePageSize)
		for _, oldestFirst := range []bool{true, false} {
			expected := slices.Clone(want)
			if !oldestFirst {
				slices.Reverse(expected)
			}
			label := fmt.Sprintf(
				"%s oldestFirst=%v", addr.String(), oldestFirst,
			)
			recorder.take()
			iter, err := adapter.Matches(
				context.Background(),
				MatchQuery{Pattern: addr.String(), OldestFirst: oldestFirst},
			)
			require.NoError(t, err)
			var got []string
			for {
				match, ok, err := iter.Next()
				require.NoError(t, err)
				if !ok {
					break
				}
				got = append(got, fmt.Sprintf(
					"%s#%d", match.TransactionID, match.OutputIndex,
				))
			}
			iter.Close()
			require.Equal(t, expected, got, label)
			// A page boundary rereads a row, so compare membership, not
			// counts.
			read, limits := recorder.take()
			require.NotEmpty(t, read)
			require.Subset(
				t, want, read,
				"store returned outputs of other addresses for %s", label,
			)
			for _, limit := range limits {
				require.LessOrEqual(
					t, limit, historyFixturePageSize+1,
					"history read not bounded by the page for %s", label,
				)
			}
		}
	}
}
