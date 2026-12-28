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
	"net/http"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Blockfrost answers 404 for a listing of an object the chain never showed,
// and an empty list for one it did.
func requireNotFound(t *testing.T, node BlockfrostNode, path string) {
	t.Helper()
	w := serve(t, node, path)
	if assert.Equal(t, http.StatusNotFound, w.Code, path) {
		assert.Equal(
			t,
			"The requested component has not been found.",
			errorMessage(t, w.Body.String()),
			path,
		)
	}
}

func requireEmptyList(t *testing.T, node BlockfrostNode, path string) {
	t.Helper()
	w := serve(t, node, path)
	if assert.Equal(t, http.StatusOK, w.Code, path) {
		assert.JSONEq(t, `[]`, w.Body.String(), path)
	}
}

func TestAddressTransactionListingsOfUnseenAddresses(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	used, usedPayment, _ := testKeyAddress(t, 0x31, 0)
	// funded holds an output that no transaction row lists, as a genesis
	// output does.
	funded, fundedPayment, _ := testKeyAddress(t, 0x32, 0)
	unseen, unseenPayment, _ := testKeyAddress(t, 0x33, 0)
	for height := uint64(1); height <= 2; height++ {
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(
			models.Block{
				Hash: fill32(byte(height)), Slot: height * 10, Number: height,
				ID:   height + database.BlockInitialIndex,
				Cbor: []byte{byte(height)},
			}, nil,
		))
	}
	tx := seedAddressOutput(
		t, raw, db, used, fill32(0x51), 10, 1_000_000, nil, nil,
	)
	linkAddressTransaction(t, raw, used, tx.ID, 10)
	seedAddressOutput(
		t, raw, db, funded, fill32(0x52), 10, 1_000_000, nil, nil,
	)
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(20, fill32(2)),
		BlockNumber: 2,
	})

	for _, address := range []string{
		unseen.String(), paymentCredBech32(t, unseenPayment),
	} {
		base := "/api/v0/addresses/" + address
		for _, path := range []string{
			"/transactions",
			"/transactions?count=1&page=2",
			"/transactions?from=2",
			"/transactions?from=9",
			"/txs",
			"/txs?page=2",
		} {
			requireNotFound(t, adapter, base+path)
		}
	}
	for _, address := range []string{
		used.String(), paymentCredBech32(t, usedPayment),
	} {
		base := "/api/v0/addresses/" + address
		for _, path := range []string{
			"/transactions?page=2",
			"/transactions?from=2",
			"/transactions?from=9",
			"/txs?page=2",
		} {
			requireEmptyList(t, adapter, base+path)
		}
	}
	for _, address := range []string{
		funded.String(), paymentCredBech32(t, fundedPayment),
	} {
		requireEmptyList(
			t, adapter, "/api/v0/addresses/"+address+"/transactions",
		)
	}
}

func TestMetadataListingsOfUnseenLabels(t *testing.T) {
	t.Parallel()
	adapter, _ := newMetadataLabelAdapter(t, 1)
	for _, suffix := range []string{"", "/cbor"} {
		requireNotFound(t, adapter, "/api/v0/metadata/txs/labels/1000"+suffix)
		requireEmptyList(
			t, adapter, "/api/v0/metadata/txs/labels/721"+suffix+"?page=2",
		)
	}
}

func TestEpochListingsOfUnseenPools(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	registered := fx.addPool(t, bytes32of(28, 0xc3), nil)
	unseen, err := poolIDString(bytes32of(28, 0xd4))
	require.NoError(t, err)
	for _, list := range []string{"stakes", "blocks"} {
		base := "/api/v0/epochs/1/" + list + "/"
		requireNotFound(t, fx.adapter, base+unseen)
		requireEmptyList(t, fx.adapter, base+registered)
	}
}
