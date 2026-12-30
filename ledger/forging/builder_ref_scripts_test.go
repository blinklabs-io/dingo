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

package forging

import (
	"context"
	"fmt"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// A Conway block carries at most MaxRefScriptSizePerBlock reference-script
// bytes. Selection skips a transaction that would take the block over the
// limit, as it skips one over the remaining execution-unit budget, and keeps
// trying the transactions after it.
func TestBuildBlockConwayRefScriptsPerBlockLimit(t *testing.T) {
	t.Parallel()
	creds := setupTestCredentials(t)
	perTx := conway.MaxRefScriptSizePerTx
	mempool := &mockMempool{}
	// Six transactions of the per-transaction maximum, 1200 KiB together,
	// then one with no reference scripts.
	for i := range 7 {
		refBytes := perTx
		if i == 6 {
			refBytes = 0
		}
		mempool.transactions = append(mempool.transactions, MempoolTransaction{
			Hash: fmt.Sprintf("tx%d", i+1),
			Cbor: makeMinimalTxCborWithExUnits(
				t, byte(i+1), 1, 1, // #nosec G115 -- small test index
			),
			Type:                  conway.TxTypeConway,
			ReferenceScriptsBytes: refBytes,
		})
	}
	pparams := &conway.ConwayProtocolParameters{
		MaxTxSize:        16384,
		MaxBlockBodySize: 90112,
		MaxBlockExUnits: lcommon.ExUnits{
			Memory: 62_000_000,
			Steps:  20_000_000_000,
		},
	}
	builder, err := NewDefaultBlockBuilder(BlockBuilderConfig{
		Mempool:         mempool,
		PParamsProvider: &mockPParamsProvider{pparams: pparams},
		ChainTip: &mockChainTip{tip: ochainsync.Tip{
			Point:       ocommon.Point{Slot: 1000, Hash: make([]byte, 32)},
			BlockNumber: 100,
		}},
		EpochNonce:  &mockEpochNonceProvider{epoch: 1, nonce: make([]byte, 32)},
		Credentials: creds,
	})
	require.NoError(t, err)

	block, _, err := builder.BuildBlock(context.Background(), 1001, 0)
	require.NoError(t, err)

	selected := make(map[string]bool)
	for _, tx := range block.Transactions() {
		selected[tx.Hash().String()] = true
	}
	var total uint64
	var skipped []string
	for _, tx := range mempool.transactions {
		decoded, err := conway.NewConwayTransactionFromCbor(tx.Cbor)
		require.NoError(t, err)
		if selected[decoded.Hash().String()] {
			total += tx.ReferenceScriptsBytes
		} else {
			skipped = append(skipped, tx.Hash)
		}
	}
	require.LessOrEqual(t, total, conway.MaxRefScriptSizePerBlock)
	require.Equal(t, []string{"tx6"}, skipped)
}
