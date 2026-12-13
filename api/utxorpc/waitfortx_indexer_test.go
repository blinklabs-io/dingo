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

// ledgerIndexAfterHistory is a ledger whose transaction index starts after
// every fixture transaction, as a ledger bootstrapped from a Mithril snapshot
// does, while the IndexerDB still holds the full history.
type ledgerIndexAfterHistory struct {
	UtxorpcLedgerState
}

func (ledgerIndexAfterHistory) ExistingTransactionHashes(
	context.Context,
	[][]byte,
) ([][]byte, error) {
	return nil, nil
}

// WaitForTx confirms a transaction that ReadTx on the same api-mode node
// finds in the IndexerDB, even when the ledger's own transaction index
// starts after it.
func TestConnect_WaitForTx_ConfirmsTransactionOnlyInIndexerDB(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks:     40,
		serverTimeout: 2 * time.Second,
		tune: func(cfg *UtxorpcConfig) {
			cfg.LedgerState = ledgerIndexAfterHistory{cfg.LedgerState}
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

type failingCommittedLookupDB struct {
	QueryDatabase
	err error
}

func (f failingCommittedLookupDB) CommittedTransactionHashes(
	context.Context,
	[][]byte,
) ([][]byte, error) {
	return nil, f.err
}

// A failed IndexerDB lookup ends the stream with the error rather than
// leaving the client to wait out its deadline.
func TestWaitForTxIndexerLookupError(t *testing.T) {
	t.Parallel()

	eb := newControlledWaitForTxEventBus()
	lookupErr := errors.New("indexer lookup failed")
	ledgerState := &waitForTxLedgerStub{
		transactionByHash: func([]byte) (*models.Transaction, error) {
			return nil, nil
		},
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
