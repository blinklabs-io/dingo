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
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
)

// After a fork the ledger switches to the replacing block at once, while the
// IndexerDB rolls back to the fork point and applies that block only later.
// ReadUtxos on an API node must answer from the ledger's switched live set
// throughout: never at the fork point without the replacing block's outputs.
func TestReadUtxosFollowsLedgerWhileIndexerIsAtForkPoint(t *testing.T) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 20)
	var (
		parent models.Block
		txHash []byte
	)
	for i := len(blocks) - 1; i > 0 && txHash == nil; i-- {
		blk, err := gledger.NewBlockFromCbor(blocks[i].Type, blocks[i].Cbor)
		require.NoError(t, err)
		if txs := blk.Transactions(); len(txs) > 0 {
			txHash = txs[len(txs)-1].Hash().Bytes()
			parent = blocks[i-1]
		}
	}
	require.NotNil(t, txHash, "no fixture block carries a transaction")
	tip := blocks[len(blocks)-1]

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{blocks: blocks})
	cli := queryconnect.NewQueryServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	read := func() *query.ReadUtxosResponse {
		resp, err := cli.ReadUtxos(ctx, connect.NewRequest(
			&query.ReadUtxosRequest{
				Keys: []*query.TxoRef{{Hash: txHash, Index: 0}},
			},
		))
		require.NoError(t, err)
		return resp.Msg
	}
	require.Len(t, read().GetItems(), 1, "the output is live at the tip")

	store, err := indexerdb.NewStore(h.IndexerDB, h.IndexerDB, 0)
	require.NoError(t, err)
	require.NoError(t, h.IndexerDB.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			if err := h.IndexerDB.RollbackMetadataAfterSlot(
				ctx, ocommon.NewPoint(parent.Slot, parent.Hash), txn,
			); err != nil {
				return err
			}
			return store.SetTip(indexerdb.Tip{
				Slot: parent.Slot, BlockNumber: parent.Number, Hash: parent.Hash,
			}, txn)
		},
	))

	resp := read()
	require.Len(t, resp.GetItems(), 1,
		"the replacing block's output, which the ledger holds")
	require.Equal(t, tip.Slot, resp.GetLedgerTip().GetSlot())
	require.Equal(t, tip.Hash, resp.GetLedgerTip().GetHash())
}

// failingRefsLedger is a live UTxO set whose reads fail.
type failingRefsLedger struct{ err error }

func (l failingRefsLedger) UtxosByRefsBounded(
	context.Context, []models.UtxoId, int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	return nil, ochainsync.Tip{}, l.err
}

// A store failure is the node's fault, not an unclassified one: ReadUtxos
// reports it as Internal rather than Unknown.
func TestReadUtxosStoreFailureIsInternal(t *testing.T) {
	t.Parallel()
	srv := newQuerySrv(NewAPIQueryDatabase(
		nil, nil, nil, failingRefsLedger{err: errors.New("read failed")},
	))
	_, err := srv.ReadUtxos(
		context.Background(),
		connect.NewRequest(&query.ReadUtxosRequest{Keys: readUtxosKeys()}),
	)
	require.Equal(t, connect.CodeInternal, connect.CodeOf(err))
}

// recordingRefsLedger is a live UTxO set that holds nothing and counts its
// reads.
type recordingRefsLedger struct{ reads int }

func (l *recordingRefsLedger) UtxosByRefsBounded(
	context.Context, []models.UtxoId, int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	l.reads++
	return nil, ochainsync.Tip{}, nil
}

// A reference whose hash is not a 32-byte transaction hash names no output:
// ReadUtxos refuses it rather than let the lookup fit it to one.
func TestReadUtxosRejectsMalformedHash(t *testing.T) {
	t.Parallel()
	for _, n := range []int{0, 31, 33} {
		live := &recordingRefsLedger{}
		srv := newQuerySrv(NewAPIQueryDatabase(nil, nil, nil, live))
		_, err := srv.ReadUtxos(
			context.Background(),
			connect.NewRequest(&query.ReadUtxosRequest{
				Keys: []*query.TxoRef{{Hash: make([]byte, n)}},
			}),
		)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err),
			"%d-byte hash", n)
		require.Zero(t, live.reads, "%d-byte hash", n)
	}
}

// Outputs by reference come from the live set, so the IndexerDB lagging the
// ledger, as it does through a fork, does not refuse them.
func TestReadUtxosFromLiveSetIgnoresIndexerReadiness(t *testing.T) {
	t.Parallel()
	live := &recordingRefsLedger{}
	srv := newQuerySrv(NewAPIQueryDatabase(
		nil, nil,
		func(indexerdb.Kind) (bool, error) { return false, nil },
		live,
	))
	_, err := srv.ReadUtxos(
		context.Background(),
		connect.NewRequest(&query.ReadUtxosRequest{Keys: readUtxosKeys()}),
	)
	require.NotEqual(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Equal(t, 1, live.reads)
}
