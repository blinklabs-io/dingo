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
	"encoding/hex"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Preview transaction fbbf202f8d929db7767a2a6287f4400d295ba577a97f682af49a98b7d92f838b,
// which Blockfrost reports at 293 bytes.
func TestTransactionSizeOmitsValidityFlag(t *testing.T) {
	t.Parallel()

	txCbor, err := hex.DecodeString(strings.Join([]string{
		"84a400818258200a931f243318a8f739d21833e485ec96e6dfa1fde5928f021e",
		"37025b33dfe0a700018282583900ff07597542fd5a40f38b9528940134dea546",
		"f69797b400952b35b0d272715e17c335384378239b830eca11de0f76f436c231",
		"337395a4acdf1a000f424082583900ff07597542fd5a40f38b9528940134dea5",
		"46f69797b400952b35b0d272715e17c335384378239b830eca11de0f76f436c2",
		"31337395a4acdf1b000000024cd2da79021a0002922d161a0727351aa1008182",
		"5820492d5d84f4cc4cf31231cd26285ee398ded94c590509bc0c87424a9b5285",
		"db2858407c52bc27438225ff068d0088ca00f6e59a376d61bcd153238a0bbb0d",
		"2b73abc2efdcbc150acbe07722c8dcc68a822e4b4430184a4312db1ce954e974",
		"acf51b0ff5f6",
	}, ""))
	require.NoError(t, err)
	require.Len(t, txCbor, 294)
	assert.Equal(t, 293, transactionSize(txCbor))

	// A three-element transaction carries no flag.
	threeElement := append([]byte{0x83}, txCbor[1:len(txCbor)-2]...)
	threeElement = append(threeElement, 0xf6)
	assert.Equal(t, len(threeElement), transactionSize(threeElement))
}

func TestTransactionUtxoCountMatchesDbSync(t *testing.T) {
	t.Parallel()

	refs := func(n int) []models.Utxo { return make([]models.Utxo, n) }
	collateralReturn := &models.Utxo{}
	valid := &models.Transaction{
		Valid:            true,
		Inputs:           refs(1),
		Outputs:          refs(1),
		Collateral:       refs(1),
		ReferenceInputs:  refs(194),
		CollateralReturn: collateralReturn,
	}
	assert.Equal(t, 2, transactionUtxoCount(valid),
		"reference inputs and collateral are not recorded for a valid tx")

	invalid := *valid
	invalid.Valid = false
	invalid.Collateral = refs(2)
	assert.Equal(t, 3, transactionUtxoCount(&invalid),
		"an invalid tx consumes its collateral and produces its return")
	invalid.CollateralReturn = nil
	assert.Equal(t, 2, transactionUtxoCount(&invalid))
}

func TestSlotLeaderNameForGenesisDelegate(t *testing.T) {
	t.Parallel()

	var issuer lcommon.IssuerVkey
	copy(issuer[:], bytes.Repeat([]byte{0x5a}, len(issuer)))
	hash := issuer.Hash()

	assert.Equal(
		t,
		"ShelleyGenesis-"+hash.String()[:16],
		slotLeaderName(issuer, []lcommon.Blake2b224{{0x01}, hash}),
	)
	assert.Equal(t, issuer.PoolId(), slotLeaderName(issuer, nil),
		"a pool issuer keeps its pool ID")
}

func TestBlockResponseWithoutTransactionsHasNullTotals(t *testing.T) {
	t.Parallel()

	resp := blockResponse(BlockInfo{TxCount: 0, Output: "0", Fees: "0"})
	assert.Nil(t, resp.Output)
	assert.Nil(t, resp.Fees)

	resp = blockResponse(BlockInfo{TxCount: 2, Output: "10", Fees: "1"})
	require.NotNil(t, resp.Output)
	require.NotNil(t, resp.Fees)
	assert.Equal(t, "10", *resp.Output)
	assert.Equal(t, "1", *resp.Fees)
}

func TestNodeAdapterTransactionReportsLedgerSize(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	adapter.slotTime = testSlotTime
	root, err := mockfixtures.ExtractEmbeddedFixtures(t.TempDir())
	require.NoError(t, err)
	block := goldenBlock(t, root, "Block_Conway")
	hash := indexDepositTestBlock(t, adapter, db, raw, block, 6)
	ppCbor, err := cbor.Encode(mockledger.NewMockConwayProtocolParams())
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(ppCbor, block.SlotNumber(), 1, 6, nil))
	txCbor := block.Transactions()[0].Cbor()
	require.NotEqual(t, len(txCbor), transactionSize(txCbor),
		"fixture must carry the validity flag")

	got, err := adapter.Transaction(t.Context(), hash)
	require.NoError(t, err)
	assert.Equal(t, transactionSize(txCbor), got.Size)
}
