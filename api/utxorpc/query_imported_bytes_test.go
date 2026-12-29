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
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
)

// A core node serves native_bytes from the live UTxO set. A ledger-state
// import writes each output re-encoded from the snapshot, and the Mithril
// restore then puts back the bytes the producing block carries, so
// native_bytes is the output's bytes on chain.
func TestCoreQueryServiceServesRestoredChainBytesOfImportedOutput(
	t *testing.T,
) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 20)

	// A plain lovelace output of the fixture chain and its block.
	var (
		ref        models.UtxoId
		chainBytes []byte
		addrBytes  []byte
		coin       uint64
		producer   *models.Block
	)
	for i := range blocks {
		if producer != nil {
			break
		}
		blk, err := gledger.NewBlockFromCbor(blocks[i].Type, blocks[i].Cbor)
		if err != nil {
			continue
		}
		for _, tx := range blk.Transactions() {
			for _, u := range tx.Produced() {
				out := u.Output
				if out.Assets() != nil || out.Datum() != nil ||
					out.DatumHash() != nil || out.ScriptRef() != nil ||
					len(out.Cbor()) == 0 {
					continue
				}
				addrBytes, err = out.Address().Bytes()
				require.NoError(t, err)
				coin = out.Amount().Uint64()
				ref = models.UtxoId{Hash: u.Id.Id().Bytes(), Idx: u.Id.Index()}
				chainBytes = bytes.Clone(out.Cbor())
				producer = &blocks[i]
				break
			}
			if producer != nil {
				break
			}
		}
	}
	if producer == nil {
		t.Fatalf("fixture chain has no plain output")
	}

	// The import writes the post-Alonzo map form; where the chain already
	// carries that, the legacy array form stands in as a re-encoding that
	// decodes to the same output.
	imported, err := cbor.Encode(map[uint64]any{0: addrBytes, 1: coin})
	require.NoError(t, err)
	if bytes.Equal(imported, chainBytes) {
		imported, err = cbor.Encode([]any{addrBytes, coin})
		require.NoError(t, err)
	}
	require.NotEqual(t, chainBytes, imported)

	core := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		blocks: blocks,
		tune: func(cfg *UtxorpcConfig) {
			l, ok := cfg.LedgerState.(QueryLedger)
			require.True(t, ok)
			cfg.QueryDatabase = NewLedgerQueryDatabase(l)
		},
	})
	cli := queryconnect.NewQueryServiceClient(
		core.Client, core.Server.URL, connect.WithGRPC(),
	)
	set := livesettest.OpenLedgerDB(t, core.DB)
	tip := core.LS.Tip().Point
	require.NoError(t, set.ApplyUtxoChanges(nil, []ledger.UtxoEvent{{
		Point: tip, Removed: []models.UtxoId{ref},
	}}))
	require.NoError(t, set.ApplyUtxoChanges(nil, []ledger.UtxoEvent{{
		Point: tip, Added: []ledger.UtxoOutput{{Ref: ref, Cbor: imported}},
	}}))

	n, err := set.RestoreChainBytes(
		producer.Type, producer.Slot, producer.Hash, producer.Cbor,
	)
	require.NoError(t, err)
	require.Equal(t, 1, n, "outputs restored")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	read, err := cli.ReadUtxos(ctx, connect.NewRequest(&query.ReadUtxosRequest{
		Keys: []*query.TxoRef{{Hash: ref.Hash, Index: ref.Idx}},
	}))
	require.NoError(t, err)
	items := read.Msg.GetItems()
	if len(items) != 1 {
		t.Fatalf("ReadUtxos returned %d items, want 1", len(items))
	}
	require.Equal(
		t, chainBytes, items[0].GetNativeBytes(),
		"ReadUtxos served the import's re-encoding, not the chain bytes",
	)
}
