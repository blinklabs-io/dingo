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

package utxorpc

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	utxorpcCardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
)

// commitBeforeTipRead is the IndexerDB's sync-state store, except that the
// first tip read after armed is set commits a block first: the writer
// indexing a block while a query is between its reads.
type commitBeforeTipRead struct {
	indexerdb.StateStore
	armed  atomic.Bool
	commit func() error
}

func (s *commitBeforeTipRead) GetSyncState(
	key string,
	txn *database.Txn,
) (string, error) {
	if key == indexerdb.TipSyncKey && s.armed.CompareAndSwap(true, false) {
		if err := s.commit(); err != nil {
			return "", err
		}
	}
	return s.StateStore.GetSyncState(key, txn)
}

// A block the IndexerDB commits while ReadUtxos or SearchUtxos is answering
// must either be wholly in the response or not at all: the ledger_tip names
// the state the items were read from, so a client following the chain from
// it sees every output exactly once.
func TestQueryLedgerTipMatchesItsItems(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"ReadUtxos", "SearchUtxos"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			_, _, pendingTx, pendingBlock := firstTwoTxsInFixtureBlocks(t, 40)
			hook := &commitBeforeTipRead{}
			var (
				indexer *database.Database
				store   *indexerdb.Store
			)
			h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
				numBlocks:       40,
				skipIndexTxHash: pendingTx.Hash().Bytes(),
				tune: func(cfg *UtxorpcConfig) {
					iq, ok := cfg.QueryDatabase.(*indexerQueryDatabase)
					require.True(t, ok)
					indexer = iq.db
					hook.StateStore = iq.db
					var err error
					store, err = indexerdb.NewStore(iq.db, hook, 0)
					require.NoError(t, err)
					cfg.QueryDatabase = NewIndexerQueryDatabase(
						iq.db, store, nil,
					)
				},
			})

			blk, err := gledger.NewBlockFromCbor(
				pendingBlock.Type, pendingBlock.Cbor,
			)
			require.NoError(t, err)
			txIdx := -1
			for i, tx := range blk.Transactions() {
				if tx.Hash() == pendingTx.Hash() {
					txIdx = i
				}
			}
			require.GreaterOrEqual(t, txIdx, 0)
			offsets, err := database.NewBlockIndexer(
				pendingBlock.Slot, pendingBlock.Hash,
			).ComputeOffsets(pendingBlock.Cbor, blk)
			require.NoError(t, err)
			oldTip, err := store.Tip(nil)
			require.NoError(t, err)
			newTip := indexerdb.Tip{
				Slot:        oldTip.Slot + 1,
				BlockNumber: oldTip.BlockNumber + 1,
				Hash:        bytes.Repeat([]byte{0xee}, 32),
			}
			hook.commit = func() error {
				return indexer.Transaction(context.Background(), true).Do(
					func(txn *database.Txn) error {
						if err := indexer.SetTransaction(
							context.Background(),
							pendingTx,
							ocommon.NewPoint(pendingBlock.Slot, pendingBlock.Hash),
							uint32(txIdx), // #nosec G115 -- fixture index
							0, nil, nil, offsets, txn, 0,
						); err != nil {
							return err
						}
						return store.SetTip(newTip, txn)
					},
				)
			}

			cli := queryconnect.NewQueryServiceClient(
				h.Client, h.Server.URL, connect.WithGRPC(),
			)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			pendingHash := pendingTx.Hash().Bytes()
			pendingAddr, err := pendingTx.Outputs()[0].Address().Bytes()
			require.NoError(t, err)
			read := func() (*query.ChainPoint, bool) {
				var (
					tip   *query.ChainPoint
					items []*query.AnyUtxoData
				)
				if method == "ReadUtxos" {
					resp, err := cli.ReadUtxos(ctx, connect.NewRequest(
						&query.ReadUtxosRequest{Keys: []*query.TxoRef{
							{Hash: pendingHash, Index: 0},
						}},
					))
					require.NoError(t, err)
					tip, items = resp.Msg.GetLedgerTip(), resp.Msg.GetItems()
				} else {
					resp, err := cli.SearchUtxos(ctx, connect.NewRequest(
						&query.SearchUtxosRequest{
							Predicate: addressPredicate(
								&utxorpcCardano.AddressPattern{
									ExactAddress: pendingAddr,
								},
							),
						},
					))
					require.NoError(t, err)
					tip, items = resp.Msg.GetLedgerTip(), resp.Msg.GetItems()
				}
				for _, item := range items {
					if bytes.Equal(item.GetTxoRef().GetHash(), pendingHash) &&
						item.GetTxoRef().GetIndex() == 0 {
						return tip, true
					}
				}
				return tip, false
			}

			hook.armed.Store(true)
			tip, holdsOutput := read()
			require.False(t, hook.armed.Load(), "the block was not committed")
			if holdsOutput {
				require.Equal(t, newTip.Slot, tip.GetSlot())
				require.Equal(t, newTip.Hash, tip.GetHash())
			} else {
				require.Equal(
					t, oldTip.Slot, tip.GetSlot(),
					"ledger_tip names a block whose outputs the response does not hold",
				)
				require.Equal(t, oldTip.Hash, tip.GetHash())
			}

			tip, holdsOutput = read()
			require.True(t, holdsOutput, "the committed block's output")
			require.Equal(t, newTip.Slot, tip.GetSlot())
			require.Equal(t, newTip.BlockNumber, tip.GetHeight())
		})
	}
}
