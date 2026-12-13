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
	"fmt"
	"net/http"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// seedChainWithAbsentIndexerTip stores a chain and then points the IndexerDB
// tip at a block the block store does not hold: the state a rollback leaves
// when it deletes blocks before the indexer tip moves.
func seedChainWithAbsentIndexerTip(t *testing.T) *NodeAdapter {
	t.Helper()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	adapter, raw, _ := newDBBackedAdapter(t, nodeConfig)
	seedEpochs(t, adapter, raw, 0, 1)
	chain := seedChain(t, adapter, 3)
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point: ocommon.NewPoint(
			chain[2].SlotNumber()+10,
			[]byte("rolled-back-block-hash-00000"),
		),
		BlockNumber: chain[2].BlockNumber() + 1,
	})
	return adapter
}

func TestAbsentIndexerTipIsUnavailableForNeighborListing(t *testing.T) {
	t.Parallel()
	adapter := seedChainWithAbsentIndexerTip(t)
	_, _, err := adapter.neighborBlocks(
		context.Background(), "1", PaginationParams{Count: 5, Page: 1}, true,
	)
	require.ErrorIs(t, err, ErrTipBlockUnavailable)
}

func TestAbsentIndexerTipIsUnavailableForBlockNextBlock(t *testing.T) {
	t.Parallel()
	adapter := seedChainWithAbsentIndexerTip(t)
	_, err := adapter.BlockByHashOrNumber(context.Background(), "1")
	require.ErrorIs(t, err, ErrTipBlockUnavailable)
}

func TestAbsentIndexerTipIsUnavailableForBlockRangeListing(t *testing.T) {
	t.Parallel()
	adapter := seedChainWithAbsentIndexerTip(t)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x88}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	_, _, err = adapter.AddressTransactions(
		context.Background(), addr.String(), TransactionRangeParams{
			Pagination: PaginationParams{
				Count: 10, Page: 1, Order: PaginationOrderAsc,
			},
			From: &BlockRangePosition{Block: 1},
		},
	)
	require.ErrorIs(t, err, ErrTipBlockUnavailable)
}

// A block the caller names that does not exist stays a 404, not a retryable
// condition.
func TestUnknownRequestedBlockIsNotTipUnavailable(t *testing.T) {
	t.Parallel()
	adapter := seedChainWithAbsentIndexerTip(t)
	_, err := adapter.BlockByHashOrNumber(context.Background(), "2000")
	require.ErrorIs(t, err, ErrBlockNotFound)
	require.NotErrorIs(t, err, ErrTipBlockUnavailable)
}

func TestListingsAnswer503WhenTipBlockUnavailable(t *testing.T) {
	t.Parallel()
	tipErr := fmt.Errorf("resolve chain tip: %w", ErrTipBlockUnavailable)
	for _, path := range []string{
		"/api/v0/blocks/5/next",
		"/api/v0/blocks/5/previous",
		"/api/v0/blocks/5",
		"/api/v0/addresses/addr1/transactions?from=1",
		"/api/v0/addresses/addr1/txs",
		"/api/v0/accounts/stake1/transactions",
		"/api/v0/assets/" + testAsset + "/transactions",
	} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			node := &mockNode{
				addressTransactionsErr: tipErr,
				accountTransactionsErr: tipErr,
			}
			node.navErr = tipErr
			node.blockByIDErr = tipErr
			node.assetListErr = tipErr
			w := serve(t, node, path)
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Equal(t, "1", w.Header().Get("Retry-After"))
		})
	}
}
