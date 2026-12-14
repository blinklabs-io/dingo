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
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The Blockfrost API is case sensitive with lower-case hex: upper or mixed
// case names nothing, even when the lower-case form exists.
func TestHandleUpperCaseHexPathIsNotFound(t *testing.T) {
	t.Parallel()
	const notFound = `{"status_code":404,"error":"Not Found","message":"The requested component has not been found."}`
	txHash := strings.Repeat("c8", 32)
	asset := "f6f49b186751e61f1fb8c64e7504e771f968cea9f4d11f5222b169e3744d494e"
	policy := asset[:56]
	mixed := func(s string) string {
		i := strings.IndexAny(s, "abcdef")
		return s[:i] + strings.ToUpper(s[i:i+1]) + s[i+1:]
	}
	upperTail := func(s string) string {
		return s[:len(s)-4] + strings.ToUpper(s[len(s)-4:])
	}
	newNode := func() *mockNode {
		n := &mockNode{}
		n.asset = AssetInfo{Asset: asset}
		n.assetHolders = []AssetHolderInfo{{Address: "addr1", Quantity: "1"}}
		n.assetHoldersTotal = 1
		n.assetList = []AssetListItemInfo{{Asset: asset, Quantity: "1"}}
		n.assetHistory = []AssetHistoryItemInfo{{TxHash: txHash}}
		n.assetTxs = []AssetTransactionInfo{{TxHash: txHash}}
		n.assetUTXOs = []AssetUTXOInfo{{TxHash: txHash}}
		n.assetTotal = 1
		n.addressAssetUTXO = []AddressUTXOInfo{{TxHash: txHash}}
		n.addressTotalN = 1
		n.scriptInfo = ScriptInfo{Hash: testScriptHash, Type: "timelock"}
		n.datumJSON = []byte(`{"int":1}`)
		n.datumCBOR = "01"
		n.proposal.value = GovernanceProposalDetailInfo{
			GovernanceProposalInfo: GovernanceProposalInfo{TxHash: txHash},
		}
		n.proposalVotes.items = []GovernanceProposalVoteInfo{{TxHash: txHash, Vote: "yes"}}
		n.proposalVotes.total = 1
		n.proposalWithdrawals.items = []GovernanceWithdrawalInfo{{StakeAddress: "stake_test1w", Amount: "5"}}
		n.proposalWithdrawals.total = 1
		return n
	}

	// An upper-case proposal's votes and withdrawals are an empty list, so
	// the lower-case answer must be the populated one: an empty list there
	// would mean the identifier no longer resolves.
	votes := `[{"tx_hash":"` + txHash + `","cert_index":0,"voter_role":"","voter":"","vote":"yes","counted":false}]`
	withdrawals := `[{"stake_address":"stake_test1w","amount":"5"}]`

	for _, tc := range []struct {
		path  string
		body  string
		lower string
	}{
		{"/txs/" + strings.ToUpper(txHash), notFound, ""},
		{"/txs/" + mixed(txHash) + "/utxos", notFound, ""},
		{"/txs/" + upperTail(txHash) + "/metadata", notFound, ""},
		{"/txs/" + strings.ToUpper(txHash) + "/cbor", notFound, ""},
		{"/assets/" + strings.ToUpper(asset), notFound, ""},
		{"/assets/" + mixed(asset), notFound, ""},
		{"/assets/" + upperTail(asset), notFound, ""},
		{"/assets/" + strings.ToUpper(asset) + "/history", notFound, ""},
		{"/assets/" + mixed(asset) + "/txs", notFound, ""},
		{"/assets/" + upperTail(asset) + "/transactions", notFound, ""},
		{"/assets/" + strings.ToUpper(asset) + "/addresses", notFound, ""},
		{"/assets/" + mixed(asset) + "/utxos", notFound, ""},
		{"/assets/policy/" + strings.ToUpper(policy), notFound, ""},
		{"/assets/policy/" + mixed(policy), notFound, ""},
		{"/addresses/addr1/utxos/" + strings.ToUpper(asset), notFound, ""},
		{"/addresses/addr1/utxos/" + upperTail(asset), notFound, ""},
		{"/scripts/" + strings.ToUpper(testScriptHash), notFound, ""},
		{"/scripts/" + mixed(testScriptHash) + "/json", notFound, ""},
		{"/scripts/" + upperTail(testScriptHash) + "/cbor", notFound, ""},
		{"/scripts/" + strings.ToUpper(testScriptHash) + "/redeemers", notFound, ""},
		{"/scripts/" + strings.ToUpper(testScriptHash) + "/utxos", notFound, ""},
		{"/scripts/datum/" + strings.ToUpper(testDatumHash), notFound, ""},
		{"/scripts/datum/" + mixed(testDatumHash) + "/cbor", notFound, ""},
		{"/governance/proposals/" + strings.ToUpper(txHash) + "/0", notFound, ""},
		{"/governance/proposals/" + mixed(txHash) + "/0", notFound, ""},
		{"/governance/proposals/" + strings.ToUpper(txHash) + "/0/votes", `[]`, votes},
		{"/governance/proposals/" + strings.ToUpper(txHash) + "/0/withdrawals", `[]`, withdrawals},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			w := serve(t, newNode(), "/api/v0"+tc.path)
			assert.JSONEq(t, tc.body, w.Body.String())
			if tc.body == notFound {
				assert.Equal(t, http.StatusNotFound, w.Code)
			} else {
				assert.Equal(t, http.StatusOK, w.Code)
			}

			// The lower-case form of the same identifier is still found.
			lower := strings.ToLower(tc.path)
			w = serve(t, newNode(), "/api/v0"+lower)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			if tc.lower != "" {
				assert.JSONEq(t, tc.lower, w.Body.String())
			}
		})
	}
}

// A block hash in upper or mixed case names no block, for the block and every
// endpoint that resolves one; the height and the lower-case hash still do.
func TestNodeAdapterResolveBlockUpperCaseHashIsNotFound(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	chain := seedChain(t, adapter, 3)
	block := chain[1]
	lower := hex.EncodeToString(block.Hash().Bytes())
	i := strings.IndexAny(lower, "abcdef")
	require.GreaterOrEqual(t, i, 0)
	ctx := t.Context()

	for _, id := range []string{
		strings.ToUpper(lower),
		lower[:i] + strings.ToUpper(lower[i:i+1]) + lower[i+1:],
	} {
		_, err := adapter.resolveBlock(ctx, id)
		require.ErrorIs(t, err, ErrBlockNotFound, id)
		_, err = adapter.BlockByHashOrNumber(ctx, id)
		require.ErrorIs(t, err, ErrBlockNotFound, id)
	}
	for _, id := range []string{
		lower,
		strconv.FormatUint(block.BlockNumber(), 10),
	} {
		got, err := adapter.resolveBlock(ctx, id)
		require.NoError(t, err, id)
		require.Equal(t, block.Hash().Bytes(), got.Hash)
	}
}
