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
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// Blockfrost rejects a block number, slot or epoch above the signed 32-bit
// range as malformed, where a smaller unknown one is not found.
func TestHandleNumbersAboveBlockfrostRange(t *testing.T) {
	t.Parallel()
	const (
		epochMessage = "Missing, out of range or malformed epoch_number."
		slotMessage  = "Missing, out of range or malformed slot_number."
	)
	for path, message := range map[string]string{
		"/api/v0/epochs/2147483648":              epochMessage,
		"/api/v0/epochs/2147483648/parameters":   epochMessage,
		"/api/v0/blocks/slot/2147483648":         slotMessage,
		"/api/v0/blocks/epoch/2147483648/slot/1": epochMessage,
		"/api/v0/blocks/epoch/1/slot/2147483648": slotMessage,
	} {
		w := serve(t, &mockNode{}, path)
		require.Equal(t, http.StatusBadRequest, w.Code, path)
		require.Equal(t, message, errorMessage(t, w.Body.String()), path)
	}
	// The largest in-range epoch passes validation and reaches the node,
	// which the mock answers.
	w := serve(t, &mockNode{}, "/api/v0/epochs/2147483647")
	require.Equal(t, http.StatusOK, w.Code)
}

func TestNodeAdapterBlockNumberAboveBlockfrostRange(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	_, err := adapter.resolveBlock(context.Background(), "2147483648")
	require.ErrorIs(t, err, ErrInvalidBlockID)
	_, err = adapter.resolveBlock(context.Background(), "2147483647")
	require.ErrorIs(t, err, ErrBlockNotFound)
}

// A transaction hash that is not one names no proposal: its vote and
// withdrawal lists are empty, after pagination is checked.
func TestHandleProposalListsForUnknownHash(t *testing.T) {
	t.Parallel()
	for _, part := range []string{"votes", "withdrawals"} {
		path := "/api/v0/governance/proposals/not-a-tx-hash/0/" + part
		w := serve(t, &mockNode{}, path)
		require.Equal(t, http.StatusOK, w.Code, path)
		require.JSONEq(t, `[]`, w.Body.String(), path)
		w = serve(t, &mockNode{}, path+"?count=0")
		require.Equal(t, http.StatusBadRequest, w.Code, path)
	}
}

// Blockfrost's schema checks pagination before the script lookup, so bad
// pagination wins over a hash that names nothing.
func TestHandleScriptListingsCheckPaginationFirst(t *testing.T) {
	t.Parallel()
	for _, part := range []string{"redeemers", "utxos"} {
		w := serve(t, &mockNode{}, "/api/v0/scripts/abc/"+part+"?count=0")
		require.Equal(t, http.StatusBadRequest, w.Code, part)
		require.Equal(
			t,
			"querystring/count must be >= 1",
			errorMessage(t, w.Body.String()),
			part,
		)
	}
}
