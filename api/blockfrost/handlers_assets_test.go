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
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHandleAssetsList(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, path string }{
		{"all", "/api/v0/assets"},
		{"policy", "/api/v0/assets/policy/" + testPolicy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			node := &mockNode{}
			node.assetList = []AssetListItemInfo{
				{Asset: testAsset, Quantity: "10"},
				{Asset: testPolicy, Quantity: "0"},
			}
			node.assetTotal = 205
			w := serve(t, node, tc.path+"?count=2&page=3&order=desc")
			require.Equal(t, http.StatusOK, w.Code)
			require.JSONEq(t, `[
{"asset":"`+testAsset+`","quantity":"10"},
{"asset":"`+testPolicy+`","quantity":"0"}]`, w.Body.String())
			require.Equal(t, "205", w.Header().Get("X-Pagination-Count-Total"))
			require.Equal(t, "103", w.Header().Get("X-Pagination-Page-Total"))
			node.mu.Lock()
			defer node.mu.Unlock()
			require.Equal(
				t,
				PaginationParams{Count: 2, Page: 3, Order: "desc"},
				node.lastAssetParams,
			)
			if tc.name == "policy" {
				require.Equal(t, testPolicy, node.lastPolicyID)
			}
		})
	}
}

func TestHandleAssetsListEmptyAndInvalid(t *testing.T) {
	t.Parallel()
	w := serve(t, &mockNode{}, "/api/v0/assets")
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `[]`, w.Body.String())
	require.Equal(t, "0", w.Header().Get("X-Pagination-Count-Total"))

	for path, message := range map[string]string{
		"/api/v0/assets?count=101":                        "querystring/count must be <= 100",
		"/api/v0/assets/policy/" + testPolicy + "?page=0": "querystring/page must be >= 1",
	} {
		w := serve(t, &mockNode{}, path)
		require.Equal(t, http.StatusBadRequest, w.Code, path)
		require.Equal(t, message, errorMessage(t, w.Body.String()), path)
	}
	for _, policy := range []string{"abcd", strings.Repeat("z", 56), testAsset} {
		w := serve(t, &mockNode{}, "/api/v0/assets/policy/"+policy)
		require.Equal(t, http.StatusBadRequest, w.Code, policy)
		require.Contains(t, w.Body.String(), "Invalid or malformed policy format.")
	}
	node := &mockNode{}
	node.assetListErr = errors.New("boom")
	w = serve(t, node, "/api/v0/assets")
	require.Equal(t, http.StatusInternalServerError, w.Code)

	node = &mockNode{}
	node.assetListErr = ErrAssetNotFound
	w = serve(t, node, "/api/v0/assets/policy/"+testPolicy)
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Contains(t, w.Body.String(), "The requested component has not been found.")
}

func TestHandleAssetListingsMapErrors(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"history", "txs", "transactions", "utxos"} {
		path := "/api/v0/assets/" + testAsset + "/" + route
		node := &mockNode{}
		node.assetListErr = ErrAssetNotFound
		w := serve(t, node, path)
		require.Equal(t, http.StatusNotFound, w.Code, route)
		require.Contains(
			t,
			w.Body.String(),
			"The requested component has not been found.",
		)

		node = &mockNode{}
		node.assetListErr = errors.New("boom")
		w = serve(t, node, path)
		require.Equal(t, http.StatusInternalServerError, w.Code, route)

		w = serve(t, &mockNode{}, "/api/v0/assets/abcd/"+route)
		require.Equal(t, http.StatusBadRequest, w.Code, route)
		require.Contains(t, w.Body.String(), "Invalid or malformed asset format.")

		w = serve(t, &mockNode{}, path+"?count=0")
		require.Equal(t, http.StatusBadRequest, w.Code, route)
		require.Equal(
			t,
			"querystring/count must be >= 1",
			errorMessage(t, w.Body.String()),
			route,
		)
	}
}

func TestHandleAssetTransactions(t *testing.T) {
	t.Parallel()
	rows := []AssetTransactionInfo{
		{TxHash: "aa", TxIndex: 2, BlockHeight: 7, BlockTime: 70},
		{TxHash: "bb", TxIndex: 0, BlockHeight: 8, BlockTime: 80},
	}
	node := &mockNode{}
	node.assetTxs = rows
	node.assetTotal = 9
	w := serve(
		t, node,
		"/api/v0/assets/"+testAsset+"/transactions?from=5:1&to=9&count=2",
	)
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `[
{"tx_hash":"aa","tx_index":2,"block_height":7,"block_time":70},
{"tx_hash":"bb","tx_index":0,"block_height":8,"block_time":80}]`, w.Body.String())
	require.Equal(t, "9", w.Header().Get("X-Pagination-Count-Total"))
	require.Equal(t, "5", w.Header().Get("X-Pagination-Page-Total"))
	node.mu.Lock()
	got := node.lastAssetRange
	node.mu.Unlock()
	require.NotNil(t, got.From)
	require.Equal(t, uint64(5), got.From.Block)
	require.NotNil(t, got.From.Index)
	require.Equal(t, uint32(1), *got.From.Index)
	require.NotNil(t, got.To)
	require.Equal(t, uint64(9), got.To.Block)

	w = serve(
		t,
		&mockNode{},
		"/api/v0/assets/"+testAsset+"/transactions?from=x",
	)
	require.Equal(t, http.StatusBadRequest, w.Code)
	w = serve(
		t,
		&mockNode{},
		"/api/v0/assets/"+testAsset+"/transactions?from=9&to=3",
	)
	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleAssetLegacyTransactionsReturnsHashes(t *testing.T) {
	t.Parallel()
	node := &mockNode{}
	node.assetTxs = []AssetTransactionInfo{{TxHash: "aa"}, {TxHash: "bb"}}
	node.assetTotal = 2
	w := serve(t, node, "/api/v0/assets/"+testAsset+"/txs?from=5&order=desc")
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `["aa","bb"]`, w.Body.String())
	require.Equal(t, "2", w.Header().Get("X-Pagination-Count-Total"))
	node.mu.Lock()
	defer node.mu.Unlock()
	// The deprecated listing takes no block range.
	require.Nil(t, node.lastAssetRange.From)
	require.Equal(t, "desc", node.lastAssetRange.Pagination.Order)
}

// "policy" and a real asset id both live under /assets/{x}/..., and the
// literal must not capture an asset's own sub-resources or vice versa.
func TestHandleAssetRoutesDoNotShadowEachOther(t *testing.T) {
	t.Parallel()
	node := &mockNode{}
	node.assetHolders = []AssetHolderInfo{{Address: "addr1", Quantity: "1"}}
	node.assetHoldersTotal = 1
	w := serve(t, node, "/api/v0/assets/"+testAsset+"/addresses")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), "addr1")

	w = serve(t, node, "/api/v0/assets/policy/addresses")
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Contains(t, w.Body.String(), "Invalid or malformed policy format.")

	w = serve(t, node, "/api/v0/assets/"+testAsset+"/unknown")
	require.Equal(t, http.StatusBadRequest, w.Code)

	w = serve(
		t,
		&mockNode{asset: AssetInfo{Asset: testAsset}},
		"/api/v0/assets/"+testAsset,
	)
	require.Equal(t, http.StatusOK, w.Code)
}

// Blockfrost's asset object has no ASCII rendering of the name, and an asset
// minted with an empty name has a null asset_name.
func TestHandleAssetMatchesBlockfrostNameFields(t *testing.T) {
	t.Parallel()
	node := &mockNode{}
	node.asset = AssetInfo{Asset: testPolicy, PolicyID: testPolicy}
	w := serve(t, node, "/api/v0/assets/"+testPolicy)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var got map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.NotContains(t, got, "asset_name_ascii")
	require.Contains(t, got, "asset_name")
	assert.Nil(t, got["asset_name"])

	node.asset.AssetName = "746f6b656e"
	w = serve(t, node, "/api/v0/assets/"+testPolicy+"746f6b656e")
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, "746f6b656e", got["asset_name"])
}

func TestHandleSwaps(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, query string
		swap        bool
		status      int
		message     string
		want        TransactionRangeParams
	}{
		{
			name:   "chain order",
			query:  "?count=1&page=2",
			status: http.StatusOK,
			want: TransactionRangeParams{Pagination: PaginationParams{
				Count: 1, Page: 2, Order: PaginationOrderAsc,
			}},
		},
		{
			name:   "price order",
			query:  "?order_by=price&order=desc&from=5&to=9",
			swap:   true,
			status: http.StatusOK,
			want: TransactionRangeParams{
				Pagination: PaginationParams{
					Count: 100, Page: 1, Order: PaginationOrderDesc,
				},
				From: &BlockRangePosition{Block: 5},
				To:   &BlockRangePosition{Block: 9},
			},
		},
		{
			name:    "unknown order_by",
			query:   "?order_by=PRICE",
			status:  http.StatusBadRequest,
			message: "Invalid order_by parameter. Supported values: price",
		},
		{
			name:    "empty order_by",
			query:   "?order_by=",
			status:  http.StatusBadRequest,
			message: "Invalid order_by parameter. Supported values: price",
		},
		{
			name:    "order_by before pagination",
			query:   "?order_by=x&count=0",
			status:  http.StatusBadRequest,
			message: "Invalid order_by parameter. Supported values: price",
		},
		{
			name:    "pagination before range",
			query:   "?count=0&from=abc",
			status:  http.StatusBadRequest,
			message: "querystring/count must be >= 1",
		},
		{
			name:    "malformed range",
			query:   "?order_by=price&from=9&to=5",
			status:  http.StatusBadRequest,
			message: "Invalid (malformed or out of range) from/to parameter(s).",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			node := &mockNode{}
			node.assetUTXOs = []AssetUTXOInfo{{Address: "addr1", TxHash: "aa"}}
			node.assetTotal = 3
			w := serve(t, node, "/api/v0/swaps/"+testAsset+tc.query)
			require.Equal(t, tc.status, w.Code)
			node.mu.Lock()
			defer node.mu.Unlock()
			if tc.status != http.StatusOK {
				require.Equal(t, tc.message, errorMessage(t, w.Body.String()))
				require.Empty(t, node.lastAssetPolicy)
				return
			}
			require.Equal(t, tc.swap, node.lastAssetSwap)
			require.Equal(t, tc.want, node.lastAssetRange)
			require.Equal(t, testPolicy, node.lastAssetPolicy)
			require.Equal(t, []byte("nutcoin"), node.lastAssetName)
			require.Equal(t, "3", w.Header().Get("X-Pagination-Count-Total"))
			require.Contains(t, w.Body.String(), `"tx_hash":"aa"`)
		})
	}

	// The asset is checked before order_by, and an unknown asset is a 404.
	w := serve(t, &mockNode{}, "/api/v0/swaps/abc?order_by=x")
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Equal(
		t,
		"Invalid or malformed asset format.",
		errorMessage(t, w.Body.String()),
	)
	node := &mockNode{}
	node.assetListErr = ErrAssetNotFound
	w = serve(t, node, "/api/v0/swaps/"+strings.Repeat("0", 64)+"?order_by=price")
	require.Equal(t, http.StatusNotFound, w.Code)
}

// An asset ID of hex digits whose asset name has an odd number of them names
// no asset on /assets/{asset} and its history, and is malformed on the
// asset's other routes; one that is not hex is malformed.
func TestHandleAssetOddLengthIDIsNotFound(t *testing.T) {
	t.Parallel()
	const (
		notFound  = `{"status_code":404,"error":"Not Found","message":"The requested component has not been found."}`
		malformed = `{"status_code":400,"error":"Bad Request","message":"Invalid or malformed asset format."}`
		asset     = "f6f49b186751e61f1fb8c64e7504e771f968cea9f4d11f5222b169e3744d494e"
	)
	for _, id := range []string{
		asset + "a",
		asset[:len(asset)-1],
		asset[:57],
	} {
		for _, tc := range []struct {
			route string
			body  string
		}{
			{"/assets/" + id, notFound},
			{"/assets/" + id + "/history", notFound},
			{"/assets/" + id + "/txs", malformed},
			{"/assets/" + id + "/transactions", malformed},
			{"/assets/" + id + "/addresses", malformed},
			{"/assets/" + id + "/utxos", malformed},
			{"/addresses/addr1/utxos/" + id, malformed},
		} {
			t.Run(tc.route, func(t *testing.T) {
				t.Parallel()
				w := serve(t, &mockNode{}, "/api/v0"+tc.route)
				want := http.StatusBadRequest
				if tc.body == notFound {
					want = http.StatusNotFound
				}
				assert.Equal(t, want, w.Code)
				assert.JSONEq(t, tc.body, w.Body.String())
			})
		}
	}
	w := serve(t, &mockNode{}, "/api/v0/assets/"+asset[:56]+"zz")
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.JSONEq(t, malformed, w.Body.String())
}
