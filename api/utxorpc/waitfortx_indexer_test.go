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
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
	submit "github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit/submitconnect"
)

// ledgerIndexAfterHistory is a ledger loaded from imported ledger state at
// boundary, as one bootstrapped from a Mithril snapshot is, whose transaction
// index holds none of the fixture transactions the IndexerDB holds.
type ledgerIndexAfterHistory struct {
	UtxorpcLedgerState
	boundary *atomic.Uint64
}

func (ledgerIndexAfterHistory) ExistingTransactionHashes(
	context.Context,
	[][]byte,
) ([][]byte, error) {
	return nil, nil
}

func (l ledgerIndexAfterHistory) ImportedLedgerStateBoundarySlot() uint64 {
	return l.boundary.Load()
}

// WaitForTx confirms a transaction that ReadTx on the same api-mode node
// finds in the IndexerDB, even when the ledger's own transaction index
// starts after it.
func TestConnect_WaitForTx_ConfirmsTransactionOnlyInIndexerDB(t *testing.T) {
	t.Parallel()

	boundary := new(atomic.Uint64)
	boundary.Store(math.MaxUint64)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:     40,
		serverTimeout: 2 * time.Second,
		tune: func(cfg *UtxorpcConfig) {
			cfg.LedgerState = ledgerIndexAfterHistory{
				UtxorpcLedgerState: cfg.LedgerState,
				boundary:           boundary,
			}
		},
	})
	require.NotEmpty(t, h.IndexedTxHashes)
	txHash := h.IndexedTxHashes[0]
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	queryCli := queryconnect.NewQueryServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	readResp, err := queryCli.ReadTx(
		ctx,
		connect.NewRequest(&query.ReadTxRequest{Hash: txHash}),
	)
	require.NoError(t, err, "ReadTx must find the transaction")
	require.NotNil(t, readResp.Msg.GetTx())

	submitCli := submitconnect.NewSubmitServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	result := <-receiveWaitForTx(
		ctx,
		submitCli,
		&submit.WaitForTxRequest{Ref: [][]byte{txHash}},
	)
	require.NoError(t, result.err)
	require.NotNil(t, result.resp)
	require.Equal(t, submit.Stage_STAGE_CONFIRMED, result.resp.GetStage())
	require.Equal(t, txHash, result.resp.GetRef())
}

// An IndexerDB row above the ledger's boundary names a block the ledger
// applied, so a transaction there that the ledger's index lacks was rolled
// back and the indexer has yet to apply the rollback. WaitForTx confirms the
// transaction below the boundary and leaves the one above it pending.
func TestConnect_WaitForTx_IgnoresIndexerDBRowAboveLedgerBoundary(
	t *testing.T,
) {
	t.Parallel()

	boundary := new(atomic.Uint64)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:     40,
		serverTimeout: time.Second,
		tune: func(cfg *UtxorpcConfig) {
			cfg.LedgerState = ledgerIndexAfterHistory{
				UtxorpcLedgerState: cfg.LedgerState,
				boundary:           boundary,
			}
		},
	})
	require.GreaterOrEqual(t, len(h.IndexedTxHashes), 2)
	historical := h.IndexedTxHashes[0]
	rolledBack := h.IndexedTxHashes[len(h.IndexedTxHashes)-1]
	historicalSlot, ok, err := h.IndexerDB.GetTransactionSlotByHash(
		t.Context(), historical, nil,
	)
	require.NoError(t, err)
	require.True(t, ok)
	rolledBackSlot, ok, err := h.IndexerDB.GetTransactionSlotByHash(
		t.Context(), rolledBack, nil,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.Less(t, historicalSlot, rolledBackSlot)
	// The boundary block itself was loaded, not applied, so a transaction at
	// the boundary slot is historical too.
	boundary.Store(historicalSlot)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	submitCli := submitconnect.NewSubmitServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	events := receiveWaitForTxStream(
		ctx,
		submitCli,
		&submit.WaitForTxRequest{Ref: [][]byte{rolledBack, historical}},
	)
	var confirmed [][]byte
	var terminal error
	for evt := range events {
		if evt.terminal {
			terminal = evt.err
			break
		}
		require.Equal(t, submit.Stage_STAGE_CONFIRMED, evt.resp.GetStage())
		confirmed = append(confirmed, evt.resp.GetRef())
	}
	require.Equal(t, [][]byte{historical}, confirmed)
	require.Equal(t, connect.CodeDeadlineExceeded, connect.CodeOf(terminal))
}

type failingCommittedLookupDB struct {
	QueryDatabase
	err error
}

func (f failingCommittedLookupDB) CommittedTransactionSlots(
	context.Context,
	[][]byte,
) (map[string]uint64, error) {
	return nil, f.err
}

// A failed IndexerDB lookup ends the stream with the error rather than
// leaving the client to wait out its deadline.
func TestWaitForTxIndexerLookupError(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	lookupErr := errors.New("indexer lookup failed")
	boundary := new(atomic.Uint64)
	boundary.Store(math.MaxUint64)
	ledgerState := ledgerIndexAfterHistory{
		UtxorpcLedgerState: &waitForTxLedgerStub{
			transactionByHash: func([]byte) (*models.Transaction, error) {
				return nil, nil
			},
		},
		boundary: boundary,
	}
	server := &submitServiceServer{
		utxorpc: NewUtxorpc(UtxorpcConfig{
			EventBus:    eb,
			LedgerState: ledgerState,
			QueryDatabase: failingCommittedLookupDB{
				QueryDatabase: stubQueryDB(ledgerState),
				err:           lookupErr,
			},
			ServerTimeout: time.Second,
		}),
	}

	err := server.waitForTx(
		t.Context(),
		[][]byte{bytes.Repeat([]byte{0xc4}, 32)},
		func(*submit.WaitForTxResponse) error {
			t.Fatal("a failed durable lookup must not confirm the transaction")
			return nil
		},
	)
	require.ErrorIs(t, err, lookupErr)
	require.ErrorContains(t, err, "lookup committed transactions")
}
