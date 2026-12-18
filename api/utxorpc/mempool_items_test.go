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
	"encoding/hex"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/mempool"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit/submitconnect"
	"google.golang.org/protobuf/proto"
)

// requireParsedMempoolItem checks that a mempool item is referenced by the
// transaction hash and carries the same parsed transaction the other
// UTxO RPC endpoints build from those bytes.
func requireParsedMempoolItem(
	t *testing.T,
	item *submit.TxInMempool,
	txCbor []byte,
) {
	t.Helper()
	require.NotNil(t, item)
	txType, err := gledger.DetermineTransactionType(txCbor)
	require.NoError(t, err)
	want, err := gledger.NewTransactionFromCbor(txType, txCbor)
	require.NoError(t, err)
	wantParsed, err := want.Utxorpc()
	require.NoError(t, err)
	canonicalizeTxAssets(wantParsed)

	require.Equal(t, submit.Stage_STAGE_MEMPOOL, item.GetStage())
	require.Equal(t, txCbor, item.GetNativeBytes())
	require.Equal(t, want.Hash().Bytes(), item.GetRef())
	got := item.GetCardano()
	require.NotNil(t, got, "mempool item must carry the parsed transaction")
	require.Equal(t, want.Hash().Bytes(), got.GetHash())
	require.Len(t, got.GetOutputs(), len(want.Outputs()))
	require.True(
		t,
		proto.Equal(wantParsed, got),
		"parsed mempool transaction differs from the converted transaction",
	)
}

func TestConnect_ReadMempool_ItemsCarryRefAndParsedTx(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 40})
	_, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	txType, err := gledger.DetermineTransactionType(txCbor)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, h.MP.AddTransaction(ctx, txType, txCbor))

	cli := submitconnect.NewSubmitServiceClient(
		h.Client,
		h.Server.URL,
		connect.WithGRPC(),
	)
	out, err := cli.ReadMempool(
		ctx,
		connect.NewRequest(&submit.ReadMempoolRequest{}),
	)
	require.NoError(t, err)
	require.Len(t, out.Msg.GetItems(), 1)
	requireParsedMempoolItem(t, out.Msg.GetItems()[0], txCbor)
}

func TestConnect_WatchMempool_ItemCarriesRefAndParsedTx(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 40})
	txHash, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	txType, err := gledger.DetermineTransactionType(txCbor)
	require.NoError(t, err)

	cli := submitconnect.NewSubmitServiceClient(
		h.Client,
		h.Server.URL,
		connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	// The stream subscribes after the request is sent, so the event is
	// republished until the first frame arrives.
	stopPublish := make(chan struct{})
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopPublish:
				return
			case <-ticker.C:
				h.EB.Publish(
					mempool.AddTransactionEventType,
					event.NewEvent(
						mempool.AddTransactionEventType,
						mempool.AddTransactionEvent{
							Hash: hex.EncodeToString(txHash),
							Type: txType,
							Body: append([]byte(nil), txCbor...),
						},
					),
				)
			}
		}
	}()
	defer close(stopPublish)

	stream, err := cli.WatchMempool(
		ctx,
		connect.NewRequest(&submit.WatchMempoolRequest{}),
	)
	require.NoError(t, err)
	if !stream.Receive() {
		require.NoError(t, stream.Err())
		t.Fatal("WatchMempool stream closed without event frame")
	}
	requireParsedMempoolItem(t, stream.Msg().GetTx(), txCbor)
	cancel()
}

// A pooled entry whose bytes do not decode is still reported, referenced by
// the pool's hash, rather than dropped from the snapshot.
func TestReadMempool_UndecodableEntryKeepsRef(t *testing.T) {
	t.Parallel()

	txHash, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	mp := &boundsRecordingMempool{txs: []mempool.MempoolTransaction{
		{Hash: "not-hex", Cbor: []byte("garbage")},
		{Hash: hex.EncodeToString(txHash), Cbor: []byte{0xff}},
		{
			Hash: hex.EncodeToString(txHash),
			Cbor: txCbor,
			Type: mustTxType(t, txCbor),
		},
	}}
	u := NewUtxorpc(UtxorpcConfig{
		Logger:  discardLogger(),
		Mempool: mp,
	})
	srv := &submitServiceServer{utxorpc: u}

	out, err := srv.ReadMempool(
		context.Background(),
		connect.NewRequest(&submit.ReadMempoolRequest{}),
	)
	require.NoError(t, err)
	items := out.Msg.GetItems()
	require.Len(t, items, 3)

	require.Empty(t, items[0].GetRef())
	require.Nil(t, items[0].GetCardano())
	require.Equal(t, []byte("garbage"), items[0].GetNativeBytes())

	require.Equal(t, txHash, items[1].GetRef())
	require.Nil(t, items[1].GetCardano())
	require.Equal(t, []byte{0xff}, items[1].GetNativeBytes())

	requireParsedMempoolItem(t, items[2], txCbor)
}

// panickingConversionTx is a pooled transaction whose UTxO RPC conversion
// panics.
type panickingConversionTx struct {
	gledger.Transaction
}

func (panickingConversionTx) Utxorpc() (*cardano.Tx, error) {
	panic("conversion failed")
}

// A conversion that panics leaves the item referenced but unparsed instead of
// unwinding through the mempool handler.
func TestMempoolTxRecord_ConversionPanicKeepsRef(t *testing.T) {
	t.Parallel()

	txHash, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	txType := mustTxType(t, txCbor)
	decoded, err := gledger.NewTransactionFromCbor(txType, txCbor)
	require.NoError(t, err)
	srv := &submitServiceServer{utxorpc: NewUtxorpc(UtxorpcConfig{
		Logger: discardLogger(),
	})}

	var record *submit.TxInMempool
	require.NotPanics(t, func() {
		record = srv.mempoolTxRecord(
			hex.EncodeToString(txHash),
			txType,
			txCbor,
			panickingConversionTx{Transaction: decoded},
		)
	})
	require.Equal(t, txHash, record.GetRef())
	require.Nil(t, record.GetCardano())
	require.Equal(t, txCbor, record.GetNativeBytes())
}

func mustTxType(t *testing.T, txCbor []byte) uint {
	t.Helper()
	txType, err := gledger.DetermineTransactionType(txCbor)
	require.NoError(t, err)
	return txType
}

// WatchMempool masks each streamed item.
func TestConnect_WatchMempool_FieldMaskSelectsItemFields(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{numBlocks: 40})
	txHash, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	txType, err := gledger.DetermineTransactionType(txCbor)
	require.NoError(t, err)

	cli := submitconnect.NewSubmitServiceClient(
		h.Client,
		h.Server.URL,
		connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	// The stream subscribes after the request is sent, so the event is
	// republished until the first frame arrives.
	stopPublish := make(chan struct{})
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopPublish:
				return
			case <-ticker.C:
				h.EB.Publish(
					mempool.AddTransactionEventType,
					event.NewEvent(
						mempool.AddTransactionEventType,
						mempool.AddTransactionEvent{
							Hash: hex.EncodeToString(txHash),
							Type: txType,
							Body: append([]byte(nil), txCbor...),
						},
					),
				)
			}
		}
	}()
	defer close(stopPublish)

	stream, err := cli.WatchMempool(
		ctx,
		connect.NewRequest(&submit.WatchMempoolRequest{
			FieldMask: maskOf("ref"),
		}),
	)
	require.NoError(t, err)
	if !stream.Receive() {
		require.NoError(t, stream.Err())
		t.Fatal("WatchMempool stream closed without event frame")
	}
	item := stream.Msg().GetTx()
	require.Equal(t, txHash, item.GetRef())
	require.Empty(t, item.GetNativeBytes())
	require.Nil(t, item.GetCardano())
	cancel()
}

// pendingOutputMempool holds outputs of pool transactions the ledger has not
// applied.
type pendingOutputMempool struct {
	boundsRecordingMempool
	pending map[spentOutputRef]gledger.TransactionOutput
}

func (m *pendingOutputMempool) PendingOutput(
	txId lcommon.Blake2b256,
	index uint32,
) (gledger.TransactionOutput, bool) {
	out, ok := m.pending[spentOutputRef{id: txId, index: index}]
	return out, ok
}

// A pool transaction spending an output of another pool transaction matches
// an input-side predicate on that output.
func TestConnect_WatchMempool_ResolvesInputFromPendingParent(t *testing.T) {
	t.Parallel()

	txHash, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	txType := mustTxType(t, txCbor)
	decoded, err := gledger.NewTransactionFromCbor(txType, txCbor)
	require.NoError(t, err)
	require.NotEmpty(t, decoded.Consumed())
	in := decoded.Consumed()[0]
	addrA := txPatternMustAddr(t, txPatternAddrA)
	mp := &pendingOutputMempool{
		pending: map[spentOutputRef]gledger.TransactionOutput{
			{id: in.Id(), index: in.Index()}: &txPatternTestOutput{addr: addrA},
		},
	}
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Stop)
	u := NewUtxorpc(UtxorpcConfig{
		Logger:      discardLogger(),
		EventBus:    bus,
		LedgerState: &spentInputLedgerStub{},
		Mempool:     mp,
	})
	srv := httptest.NewUnstartedServer(testUtxorpcHTTPHandler(u))
	srv.Config.Protocols = unencryptedHTTP2Protocols()
	srv.Start()
	t.Cleanup(srv.Close)

	cli := submitconnect.NewSubmitServiceClient(
		newConnectH2CClient(),
		srv.URL,
		connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stopPublish := make(chan struct{})
	defer close(stopPublish)
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopPublish:
				return
			case <-ticker.C:
				bus.Publish(
					mempool.AddTransactionEventType,
					event.NewEvent(
						mempool.AddTransactionEventType,
						mempool.AddTransactionEvent{
							Hash: hex.EncodeToString(txHash),
							Type: txType,
							Body: append([]byte(nil), txCbor...),
						},
					),
				)
			}
		}
	}()

	stream, err := cli.WatchMempool(
		ctx,
		connect.NewRequest(&submit.WatchMempoolRequest{
			Predicate: matchSubmit(&cardano.TxPattern{
				Consumes: &cardano.TxOutputPattern{
					Address: &cardano.AddressPattern{
						ExactAddress: txPatternMustAddrBytes(t, txPatternAddrA),
					},
				},
			}),
		}),
	)
	require.NoError(t, err)
	if !stream.Receive() {
		t.Fatalf("WatchMempool sent no matching transaction: %v", stream.Err())
	}
	require.Equal(t, txHash, stream.Msg().GetTx().GetRef())
}

// distinctFixtureTxs returns n distinct transactions from the fixture blocks.
func distinctFixtureTxs(t *testing.T, n int) []gledger.Transaction {
	t.Helper()
	var out []gledger.Transaction
	seen := map[string]bool{}
	for _, mb := range loadTestChainBlocks(t, 200) {
		blk, err := gledger.NewBlockFromCbor(mb.Type, mb.Cbor)
		require.NoError(t, err)
		for _, tx := range blk.Transactions() {
			if seen[tx.Hash().String()] {
				continue
			}
			seen[tx.Hash().String()] = true
			out = append(out, tx)
			if len(out) == n {
				return out
			}
		}
	}
	t.Fatalf("fewer than %d distinct transactions in fixture blocks", n)
	return nil
}

func mempoolEntry(t *testing.T, tx gledger.Transaction, seq uint64) mempool.MempoolTransaction {
	t.Helper()
	return mempool.MempoolTransaction{
		Hash: tx.Hash().String(),
		Cbor: tx.Cbor(),
		Type: mustTxType(t, tx.Cbor()),
		Seq:  seq,
	}
}

func publishMempoolAdd(bus *event.EventBus, e mempool.MempoolTransaction) {
	bus.Publish(
		mempool.AddTransactionEventType,
		event.NewEvent(
			mempool.AddTransactionEventType,
			mempool.AddTransactionEvent{
				Hash: e.Hash,
				Type: e.Type,
				Body: append([]byte(nil), e.Cbor...),
				Seq:  e.Seq,
			},
		),
	)
}

// WatchMempool sends the transactions already in the pool, oldest first, and
// then each new one. A transaction admitted while the stream reads the pool
// is in that read and is sent once; one admitted and removed before the read
// is not in it and is still sent.
func TestConnect_WatchMempool_SendsThePoolFirst(t *testing.T) {
	t.Parallel()

	txs := distinctFixtureTxs(t, 5)
	older := mempoolEntry(t, txs[0], 5)
	removed := mempoolEntry(t, txs[4], 6)
	during := mempoolEntry(t, txs[1], 7)
	after := mempoolEntry(t, txs[2], 8)
	later := mempoolEntry(t, txs[3], 9)
	mp := &boundsRecordingMempool{
		// The pool's snapshot order need not be admission order.
		txs:     []mempool.MempoolTransaction{during, older},
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Stop)
	u := NewUtxorpc(UtxorpcConfig{
		Logger:      discardLogger(),
		EventBus:    bus,
		LedgerState: &spentInputLedgerStub{},
		Mempool:     mp,
	})
	srv := httptest.NewUnstartedServer(testUtxorpcHTTPHandler(u))
	srv.Config.Protocols = unencryptedHTTP2Protocols()
	srv.Start()
	t.Cleanup(srv.Close)

	cli := submitconnect.NewSubmitServiceClient(
		newConnectH2CClient(),
		srv.URL,
		connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() {
		select {
		case <-mp.entered:
		case <-ctx.Done():
			return
		}
		// Admitted after the stream subscribed: during is in the read,
		// removed left the pool before it, and after came later.
		publishMempoolAdd(bus, during)
		publishMempoolAdd(bus, removed)
		publishMempoolAdd(bus, after)
		close(mp.release)
	}()

	stream, err := cli.WatchMempool(
		ctx,
		connect.NewRequest(&submit.WatchMempoolRequest{}),
	)
	require.NoError(t, err)
	var got []string
	for _, want := range []mempool.MempoolTransaction{
		older, during, removed, after, later,
	} {
		if want.Hash == later.Hash {
			// Sent after the others, so a duplicate of during would arrive
			// before it.
			publishMempoolAdd(bus, later)
		}
		if !stream.Receive() {
			t.Fatalf("WatchMempool ended after %v: %v", got, stream.Err())
		}
		got = append(got, hex.EncodeToString(stream.Msg().GetTx().GetRef()))
	}
	require.Equal(
		t,
		[]string{
			older.Hash, during.Hash, removed.Hash, after.Hash, later.Hash,
		},
		got,
	)
}
