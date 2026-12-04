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
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

const (
	testPolicy = "b0d07d45fe9514f80213f4020e5a61241458be626841cde717cb38a7"
	testAsset  = testPolicy + "6e7574636f696e"
)

func TestHandleAddressLegacyTransactionsReturnsHashes(t *testing.T) {
	t.Parallel()
	node := &mockNode{
		addressTransactions: []AddressTransactionInfo{
			{TxHash: "aa", TxIndex: 1, BlockHeight: 7, BlockTime: 9},
			{TxHash: "bb", TxIndex: 0, BlockHeight: 8, BlockTime: 10},
		},
		addressTxsTotal: 5,
	}
	w := serve(
		t, node,
		"/api/v0/addresses/addr1/txs?count=2&page=2&order=desc&from=3&to=9",
	)
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `["aa","bb"]`, w.Body.String())
	require.Equal(t, "5", w.Header().Get("X-Pagination-Count-Total"))
	require.Equal(t, "3", w.Header().Get("X-Pagination-Page-Total"))
	got := node.lastAddressTransactionsParams
	require.Equal(
		t,
		PaginationParams{Count: 2, Page: 2, Order: "desc"},
		got.Pagination,
	)
	// The deprecated listing takes no block range.
	require.Nil(t, got.From)
	require.Nil(t, got.To)
}

func TestHandleAddressLegacyTransactionsEmptyAndErrors(t *testing.T) {
	t.Parallel()
	w := serve(t, &mockNode{}, "/api/v0/addresses/addr1/txs")
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `[]`, w.Body.String())

	w = serve(t, &mockNode{}, "/api/v0/addresses/addr1/txs?count=0")
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Equal(
		t,
		"querystring/count must be >= 1",
		errorMessage(t, w.Body.String()),
	)

	w = serve(t, &mockNode{addressTransactionsErr: ErrInvalidAddress},
		"/api/v0/addresses/bad/txs")
	require.Equal(t, http.StatusBadRequest, w.Code)

	w = serve(t, &mockNode{addressTransactionsErr: errors.New("boom")},
		"/api/v0/addresses/addr1/txs")
	require.Equal(t, http.StatusInternalServerError, w.Code)
}

func TestHandleAddressExtendedAndTotalErrors(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"extended", "total"} {
		for _, tc := range []struct {
			name   string
			err    error
			status int
		}{
			{"invalid", ErrInvalidAddress, http.StatusBadRequest},
			{"not found", ErrAddressNotFound, http.StatusNotFound},
			{"failure", errors.New("boom"), http.StatusInternalServerError},
		} {
			node := &mockNode{}
			node.addressErr = tc.err
			w := serve(t, node, "/api/v0/addresses/addr1/"+route)
			require.Equal(t, tc.status, w.Code, route+" "+tc.name)
		}
	}
}

func TestHandleAddressAssetUTXOs(t *testing.T) {
	t.Parallel()
	datum := "d8799f00ff"
	node := &mockNode{}
	node.addressAssetUTXO = []AddressUTXOInfo{{
		Address:     "addr1",
		TxHash:      "aa",
		TxIndex:     1,
		OutputIndex: 1,
		Amount: []AddressAmountInfo{
			{Unit: "lovelace", Quantity: "2"},
			{Unit: testAsset, Quantity: "1"},
		},
		Block:       "bb",
		InlineDatum: &datum,
	}}
	node.addressTotalN = 7
	w := serve(
		t, node,
		"/api/v0/addresses/addr1/utxos/"+testAsset+"?count=1&page=3&order=desc",
	)
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `[{
"address":"addr1","tx_hash":"aa","tx_index":1,"output_index":1,
"amount":[{"unit":"lovelace","quantity":"2"},{"unit":"`+testAsset+`","quantity":"1"}],
"block":"bb","data_hash":null,"inline_datum":"d8799f00ff","reference_script_hash":null}]`,
		w.Body.String())
	require.Equal(t, "7", w.Header().Get("X-Pagination-Count-Total"))
	require.Equal(t, "7", w.Header().Get("X-Pagination-Page-Total"))
	node.mu.Lock()
	defer node.mu.Unlock()
	require.Equal(t, "addr1", node.lastAddress)
	require.Equal(t, testPolicy, node.lastAssetPolicy)
	require.Equal(t, []byte("nutcoin"), node.lastAssetName)
	require.Equal(
		t,
		PaginationParams{Count: 1, Page: 3, Order: "desc"},
		node.lastAddressPage,
	)
}

func TestHandleAddressAssetUTXOsRejectsBadInput(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, path, message string
	}{
		{"short asset", "/api/v0/addresses/a/utxos/abcd", "Invalid or malformed asset format."},
		{"non hex asset", "/api/v0/addresses/a/utxos/" + strings.Repeat("zz", 28), "Invalid or malformed asset format."},
		{"bad count", "/api/v0/addresses/a/utxos/" + testAsset + "?count=0", "querystring/count must be >= 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := serve(t, &mockNode{}, tc.path)
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Equal(t, tc.message, errorMessage(t, w.Body.String()))
		})
	}
	// Blockfrost checks the address before the asset, so a well-formed
	// address the node rejects, here one for another network, is reported
	// ahead of a malformed asset.
	foreign, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkMainnet,
		bytes.Repeat([]byte{0x86}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	node := &mockNode{}
	node.utxoAddressErr = ErrInvalidAddress
	w := serve(t, node, "/api/v0/addresses/"+foreign.String()+"/utxos/abcd")
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Equal(
		t,
		"Invalid address for this network or malformed address format.",
		errorMessage(t, w.Body.String()),
	)
	node.mu.Lock()
	require.Empty(t, node.lastAssetPolicy)
	node.mu.Unlock()

	node = &mockNode{}
	node.addressErr = ErrInvalidAddress
	w = serve(t, node, "/api/v0/addresses/a/utxos/"+testAsset)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Contains(t, w.Body.String(), "Invalid address")
}

// blockingAddressNode parks both summary routes until released or until the
// request context ends.
type blockingAddressNode struct {
	*mockNode
	entered chan struct{}
	release chan struct{}
}

func (n *blockingAddressNode) wait(ctx context.Context) error {
	n.entered <- struct{}{}
	select {
	case <-n.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *blockingAddressNode) Address(
	ctx context.Context,
	_ string,
) (AddressInfo, error) {
	return AddressInfo{Address: "addr1"}, n.wait(ctx)
}

func (n *blockingAddressNode) AddressExtended(
	ctx context.Context,
	_ string,
) (AddressExtendedInfo, error) {
	return AddressExtendedInfo{Address: "addr1"}, n.wait(ctx)
}

func (n *blockingAddressNode) AddressTransactions(
	ctx context.Context,
	_ string,
	_ TransactionRangeParams,
) ([]AddressTransactionInfo, int, error) {
	return nil, 0, n.wait(ctx)
}

func newBlockingAddressNode() *blockingAddressNode {
	return &blockingAddressNode{
		mockNode: &mockNode{},
		entered:  make(chan struct{}, 8),
		release:  make(chan struct{}),
	}
}

func addressSummaryRequest(
	ctx context.Context,
	path string,
) *http.Request {
	req := httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx)
	req.RemoteAddr = "192.0.2.7:4000"
	return req
}

func TestHandleAddressPropagatesRequestContext(t *testing.T) {
	t.Parallel()
	for _, path := range []string{
		"/api/v0/addresses/addr1",
		"/api/v0/addresses/addr1/extended",
	} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			node := newBlockingAddressNode()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var releaseOnce sync.Once
			release := func() {
				releaseOnce.Do(func() { close(node.release) })
			}
			defer release()
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				w := httptest.NewRecorder()
				newTestBlockfrost(node).handler().ServeHTTP(
					w, addressSummaryRequest(ctx, path),
				)
				done <- w
			}()
			testutil.RequireReceive(
				t, node.entered, 5*time.Second, "request reached node",
			)
			cancel()
			w := testutil.RequireReceive(
				t, done, 5*time.Second,
				"handler returns once the client cancels",
			)
			// A cancelled request has no reader, so nothing is written.
			require.Equal(t, 0, w.Body.Len())
		})
	}
}

func TestHandleAddressSummaryTooLarge(t *testing.T) {
	t.Parallel()
	for _, path := range []string{
		"/api/v0/addresses/addr1",
		"/api/v0/addresses/addr1/extended",
	} {
		node := &mockNode{addressInfoErr: ErrAddressSummaryTooLarge}
		node.addressErr = ErrAddressSummaryTooLarge
		w := serve(t, node, path)
		require.Equal(t, http.StatusBadRequest, w.Code, path)
		require.Equal(
			t,
			"Address is too large to compute totals for.",
			errorMessage(t, w.Body.String()),
			path,
		)
	}
}

// blockingAggregateNode parks the address and account aggregate routes until
// released or until the request context ends.
type blockingAggregateNode struct {
	*blockingAddressNode
}

func (n *blockingAggregateNode) AddressTotal(
	ctx context.Context,
	_ string,
) (AddressTotalInfo, error) {
	return AddressTotalInfo{Address: "addr1"}, n.wait(ctx)
}

func (n *blockingAggregateNode) AccountAddressTotal(
	ctx context.Context,
	_ string,
) (AccountAddressTotalInfo, error) {
	return AccountAddressTotalInfo{StakeAddress: "stake1abc"}, n.wait(ctx)
}

func (n *blockingAggregateNode) AccountAddressAssets(
	ctx context.Context,
	_ string,
	_ PaginationParams,
) ([]AddressAmountInfo, int, error) {
	return nil, 0, n.wait(ctx)
}

func TestHandleAggregateRoutesAnswer400WhenOverBudget(t *testing.T) {
	t.Parallel()
	for _, path := range []string{
		"/api/v0/addresses/addr1/total",
		"/api/v0/accounts/stake1abc/addresses/total",
		"/api/v0/accounts/stake1abc/addresses/assets",
	} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			node := &mockNode{}
			node.addressErr = ErrAddressSummaryTooLarge
			node.accountTotal.err = ErrAddressSummaryTooLarge
			node.accountAssets.err = ErrAddressSummaryTooLarge
			w := serve(t, node, path)
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Contains(t, w.Body.String(), "is too large to compute totals for.")
		})
	}
}

func TestHandleAddressUTXOListingsNotFound(t *testing.T) {
	t.Parallel()
	for _, err := range []error{ErrAddressNotFound, ErrAssetNotFound} {
		for _, path := range []string{
			"/api/v0/addresses/addr1/utxos",
			"/api/v0/addresses/addr1/utxos/" + testAsset,
		} {
			node := &mockNode{addressUTXOsErr: err}
			node.addressErr = err
			w := serve(t, node, path)
			require.Equal(t, http.StatusNotFound, w.Code, path)
		}
	}
	node := &mockNode{}
	w := serve(t, node, "/api/v0/addresses/addr1/utxos/lovelace")
	require.Equal(t, http.StatusOK, w.Code)
	node.mu.Lock()
	defer node.mu.Unlock()
	require.Equal(t, lovelaceUnit, node.lastAssetPolicy)
}
