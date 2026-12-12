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
	"math/big"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
)

// The rollback commits after the read snapshot opens, just before the
// IndexerDB tip lookup. Both the tip and the subsequent history lookup
// must still see the state before the rollback.
func TestQueryHistoryTipSurvivesConcurrentRollback(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"ReadData", "ReadTx"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			hook := &commitBeforeTipRead{}
			var store *indexerdb.Store
			h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
				numBlocks: 40,
				tune: func(cfg *UtxorpcConfig) {
					q := cfg.QueryDatabase.(*indexerQueryDatabase)
					hook.StateStore = q.db
					var err error
					store, err = indexerdb.NewStore(q.db, hook, 0)
					require.NoError(t, err)
					cfg.QueryDatabase = NewIndexerQueryDatabase(
						q.db,
						store,
						nil,
					)
				},
			})
			ctx := t.Context()
			db := h.IndexerDB
			oldTip, err := store.Tip(nil)
			require.NoError(t, err)
			require.Positive(t, oldTip.Slot)
			srv := &queryServiceServer{utxorpc: h.U}
			var read func() (*query.ChainPoint, error)
			if method == "ReadData" {
				raw := []byte{0x19, 0x77, 0x11}
				hash := lcommon.Blake2b256Hash(raw).Bytes()
				archive := testutil.NewPayloadArchive()
				db.Metadata().(types.PayloadResolverSetter).SetPayloadResolver(
					archive,
				)
				require.NoError(
					t,
					db.Transaction(ctx, true).Do(func(txn *database.Txn) error {
						txn.Metadata().(types.PayloadLocatorSetter).SetPayloadLocator(
							archive,
						)
						return db.SetDatum(raw, oldTip.Slot, txn)
					}),
				)
				read = func() (*query.ChainPoint, error) {
					resp, err := srv.ReadData(ctx, connect.NewRequest(
						&query.ReadDataRequest{Keys: [][]byte{hash}},
					))
					if err != nil {
						return nil, err
					}
					require.Len(t, resp.Msg.GetValues(), 1)
					require.Equal(
						t,
						raw,
						resp.Msg.GetValues()[0].GetNativeBytes(),
					)
					return resp.Msg.GetLedgerTip(), nil
				}
			} else {
				require.NotEmpty(t, h.IndexedTxHashes)
				hash := h.IndexedTxHashes[len(h.IndexedTxHashes)-1]
				read = func() (*query.ChainPoint, error) {
					resp, err := srv.ReadTx(ctx, connect.NewRequest(
						&query.ReadTxRequest{Hash: hash},
					))
					if err != nil {
						return nil, err
					}
					require.Positive(t, resp.Msg.GetTx().GetBlockRef().GetSlot())
					return resp.Msg.GetLedgerTip(), nil
				}
			}
			hook.commit = func() error {
				return db.Transaction(ctx, true).
					Do(func(txn *database.Txn) error {
						if method == "ReadData" {
							if err := db.DeleteIndexedDatumsAtOrAfterSlot(1, txn); err != nil {
								return err
							}
						} else if err := db.Metadata().DeleteTransactionsAfterSlot(
							0, txn.Metadata(),
						); err != nil {
							return err
						}
						return store.SetTip(indexerdb.Tip{}, txn)
					})
			}
			hook.armed.Store(true)
			tip, err := read()
			require.NoError(t, err)
			require.False(t, hook.armed.Load(), "rollback did not run")
			require.Equal(
				t,
				oldTip.Slot,
				tip.GetSlot(),
				"history paired with the rolled-back tip",
			)
			require.Equal(t, oldTip.Hash, tip.GetHash())
			require.Equal(t, oldTip.BlockNumber, tip.GetHeight())
			_, err = read()
			require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
		})
	}
}

// A query can arrive after the set has committed a block but before the
// ledger publishes its new tip. Its rows belong to the committed tip.
func TestCoreQueryHistoryUsesCommittedTip(t *testing.T) {
	t.Parallel()
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: 40,
		tune: func(cfg *UtxorpcConfig) {
			cfg.QueryDatabase = NewFeatureLedgerQueryDatabase(
				cfg.LedgerState.(QueryLedger), nil, nil, true, nil,
			)
		},
	})
	old := h.LS.Tip()
	tip := ochainsync.Tip{
		Point: ocommon.NewPoint(
			old.Point.Slot+1,
			bytes.Repeat([]byte{0xed}, 32),
		),
		BlockNumber: old.BlockNumber + 1,
	}
	value := data.NewInteger(big.NewInt(4242))
	raw, err := data.Encode(value)
	require.NoError(t, err)
	set := livesettest.OpenLedgerDB(t, h.DB)
	require.NoError(t, set.ApplyUtxoChanges(&tip.Point, []ledger.UtxoEvent{{
		Point: tip.Point,
		Added: []ledger.UtxoOutput{{
			Ref:  models.UtxoId{Hash: bytes.Repeat([]byte{0xee}, 32)},
			Cbor: coreTestOutput(t, 0xa2, 0, &value),
		}},
	}}))
	require.NoError(t, h.DB.SetTip(tip, nil))
	require.Equal(t, old, h.LS.Tip())
	srv := &queryServiceServer{utxorpc: h.U}
	t.Run("ReadData", func(t *testing.T) {
		resp, err := srv.ReadData(t.Context(), connect.NewRequest(
			&query.ReadDataRequest{
				Keys: [][]byte{lcommon.Blake2b256Hash(raw).Bytes()},
			},
		))
		require.NoError(t, err)
		require.Len(t, resp.Msg.GetValues(), 1)
		require.Equal(t, tip.Point.Hash, resp.Msg.GetLedgerTip().GetHash())
	})
	t.Run("ReadTx", func(t *testing.T) {
		require.NotEmpty(t, h.IndexedTxHashes)
		resp, err := srv.ReadTx(t.Context(), connect.NewRequest(
			&query.ReadTxRequest{Hash: h.IndexedTxHashes[0]},
		))
		require.NoError(t, err)
		require.NotNil(t, resp.Msg.GetTx())
		require.Equal(t, tip.Point.Hash, resp.Msg.GetLedgerTip().GetHash())
	})
}
