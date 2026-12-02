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
	"math/big"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
)

// previewSlotMillis is the expected "block ms timestamp" for a slot on the
// harness's preview network, computed from the genesis alone rather than
// through the ledger's slot clock: preview has no Byron slots, so every slot
// is systemStart + slot * slotLength. cardano-node reports the same value,
// e.g. 1796009754000 for preview slot 129353754.
func previewSlotMillis(t *testing.T, slot uint64) uint64 {
	t.Helper()
	nodeCfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		"preview/config.json",
	)
	require.NoError(t, err)
	sg := nodeCfg.ShelleyGenesis()
	require.NotNil(t, sg)
	require.NotNil(t, sg.SlotLength.Rat)
	require.Zero(
		t,
		sg.SlotLength.Rat.Cmp(big.NewRat(1, 1)),
		"preview slots are one second long",
	)
	start := sg.SystemStart.UnixMilli()
	require.Positive(t, start)
	return uint64(start) + slot*1000
}

func TestConnect_ReadTip_ReportsTimestamp(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 6})
	cli := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	out, err := cli.ReadTip(ctx, connect.NewRequest(&sync.ReadTipRequest{}))
	require.NoError(t, err)
	tip := h.LS.Tip()
	require.Equal(t, tip.Point.Slot, out.Msg.GetTip().GetSlot())
	require.Equal(
		t,
		previewSlotMillis(t, tip.Point.Slot),
		out.Msg.GetTip().GetTimestamp(),
	)
}

func TestConnect_QueryLedgerTip_ReportsTimestamp(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 20})
	cli := queryconnect.NewQueryServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	want := previewSlotMillis(t, h.LS.Tip().Point.Slot)

	search, err := cli.SearchUtxos(
		ctx,
		connect.NewRequest(&query.SearchUtxosRequest{MaxItems: 1}),
	)
	require.NoError(t, err)
	require.Equal(t, want, search.Msg.GetLedgerTip().GetTimestamp())
	require.NotEmpty(t, search.Msg.GetItems())

	read, err := cli.ReadUtxos(
		ctx,
		connect.NewRequest(&query.ReadUtxosRequest{
			Keys: []*query.TxoRef{search.Msg.GetItems()[0].GetTxoRef()},
		}),
	)
	require.NoError(t, err)
	require.Equal(t, want, read.Msg.GetLedgerTip().GetTimestamp())

	params, err := cli.ReadParams(
		ctx,
		connect.NewRequest(&query.ReadParamsRequest{}),
	)
	require.NoError(t, err)
	require.Equal(t, want, params.Msg.GetLedgerTip().GetTimestamp())

	data, err := cli.ReadData(
		ctx,
		connect.NewRequest(&query.ReadDataRequest{}),
	)
	require.NoError(t, err)
	require.Equal(t, want, data.Msg.GetLedgerTip().GetTimestamp())
}

func TestConnect_ReadTx_ReportsTimestamps(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 40})
	cli := queryconnect.NewQueryServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NotEmpty(t, h.IndexedTxHashes)

	out, err := cli.ReadTx(
		ctx,
		connect.NewRequest(&query.ReadTxRequest{Hash: h.IndexedTxHashes[0]}),
	)
	require.NoError(t, err)
	blockRef := out.Msg.GetTx().GetBlockRef()
	require.NotNil(t, blockRef)
	require.Equal(
		t,
		previewSlotMillis(t, blockRef.GetSlot()),
		blockRef.GetTimestamp(),
	)
	require.Equal(
		t,
		previewSlotMillis(t, h.LS.Tip().Point.Slot),
		out.Msg.GetLedgerTip().GetTimestamp(),
	)
}

func TestConnect_FetchBlock_ReportsBlockTimestamp(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 6})
	cli := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	tip := h.LS.Tip()

	out, err := cli.FetchBlock(ctx, connect.NewRequest(&sync.FetchBlockRequest{
		Ref: []*sync.BlockRef{{Slot: tip.Point.Slot, Hash: tip.Point.Hash}},
	}))
	require.NoError(t, err)
	require.Len(t, out.Msg.GetBlock(), 1)
	block := out.Msg.GetBlock()[0].GetCardano()
	require.NotNil(t, block)
	require.Equal(t, tip.Point.Slot, block.GetHeader().GetSlot())
	require.Equal(
		t,
		previewSlotMillis(t, tip.Point.Slot),
		block.GetTimestamp(),
	)
}

func TestConnect_DumpHistory_ReportsTimestamps(t *testing.T) {
	t.Parallel()

	const n = 8
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: n})
	blocks := loadTestChainBlocks(t, n)
	cli := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	out, err := cli.DumpHistory(
		ctx,
		connect.NewRequest(&sync.DumpHistoryRequest{
			StartToken: &sync.BlockRef{
				Slot: blocks[0].Slot,
				Hash: blocks[0].Hash,
			},
			MaxItems: 3,
		}),
	)
	require.NoError(t, err)
	require.Len(t, out.Msg.GetBlock(), 3)
	for i, got := range out.Msg.GetBlock() {
		want := blocks[i+1]
		requireNativeBlockEnvelope(t, want, got.GetNativeBytes())
		require.Equal(
			t,
			previewSlotMillis(t, want.Slot),
			got.GetCardano().GetTimestamp(),
			"block at slot %d", want.Slot,
		)
	}
	next := out.Msg.GetNextToken()
	require.NotNil(t, next)
	require.Equal(t, blocks[3].Slot, next.GetSlot())
	require.Equal(t, previewSlotMillis(t, blocks[3].Slot), next.GetTimestamp())
}

func TestConnect_FollowTip_ApplyReportsBlockTimestamp(t *testing.T) {
	t.Parallel()

	const n = 8
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: n})
	blocks := loadTestChainBlocks(t, n)
	inter := blocks[5]
	cli := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := cli.FollowTip(ctx, connect.NewRequest(&sync.FollowTipRequest{
		Intersect: []*sync.BlockRef{{Slot: inter.Slot, Hash: inter.Hash}},
	}))
	require.NoError(t, err)
	requireFollowTipOpeningReset(t, stream, inter)

	for _, want := range blocks[6:] {
		require.True(
			t,
			stream.Receive(),
			"expected Apply: %s",
			followTipStreamErr(t, stream),
		)
		apply := stream.Msg().GetApply()
		require.NotNil(t, apply, "expected Apply, got %T", stream.Msg().Action)
		requireNativeBlockEnvelope(t, want, apply.GetNativeBytes())
		require.Equal(
			t,
			previewSlotMillis(t, want.Slot),
			apply.GetCardano().GetTimestamp(),
			"block at slot %d", want.Slot,
		)
	}
	cancel()
}

// preEpochLedger maps every slot to a time before the Unix epoch.
type preEpochLedger struct {
	UtxorpcLedgerState
}

func (preEpochLedger) SlotToTime(uint64) (time.Time, error) {
	return time.UnixMilli(-1000), nil
}

// The timestamp field is unsigned, so a slot time before the Unix epoch is an
// error rather than a value wrapped to the far future.
func TestPointTimestamp_RejectsPreEpochTime(t *testing.T) {
	t.Parallel()
	u := &Utxorpc{config: UtxorpcConfig{LedgerState: preEpochLedger{}}}
	_, err := u.pointTimestamp(10, make([]byte, 32))
	require.Error(t, err)
}

// Without a ledger state a real point's time cannot be computed, so it is an
// Unavailable status, as ReadState reports, rather than a nil-interface panic
// in the database-only query handlers. The origin needs no ledger.
func TestPointTimestamp_MissingLedgerStateIsUnavailable(t *testing.T) {
	t.Parallel()
	u := &Utxorpc{}
	require.NotPanics(t, func() {
		_, err := u.pointTimestamp(10, make([]byte, 32))
		require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	})
	ts, err := u.pointTimestamp(0, nil)
	require.NoError(t, err)
	require.Zero(t, ts)
}
