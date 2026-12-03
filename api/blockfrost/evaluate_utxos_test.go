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
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	suppliedTxID   = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	suppliedPolicy = "4dd621146cc23200ca53e23dce710abc2447c69d6818f30a43c73342"
	suppliedScript = "480101002324992601"
	suppliedDatum  = "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e25"
)

// The entries are the supplied-UTxO forms of Blockfrost's conformance
// fixtures: a reference script, an inline datum, and a datum hash with assets.
func TestHandleTransactionEvaluateUtxosPassesAdditionalUtxoSet(t *testing.T) {
	t.Parallel()

	node := evaluateTestNode()
	body := `{"cbor":"` + hex.EncodeToString(rawEvaluateTxCbor) + `",
"additionalUtxoSet":[
 [{"txId":"` + suppliedTxID + `","index":0},
  {"address":"addr_test1vqqszqgpqyqszqgpqyqszqgpqyqszqgpqyqszqgpqyqszqgasfzjt",
   "value":{"coins":3000000},"script":{"plutus:v3":"` + suppliedScript + `"}}],
 [{"txId":"` + suppliedTxID + `","index":1},
  {"address":"addr_test1wql5z3vh409n6694ga6yh3fcpwhgnnj6n6rdnrsu72q776gkxjpdv",
   "value":{"coins":3000000},"datum":"01"}],
 [{"txId":"` + suppliedTxID + `","index":2},
  {"address":"addr_test1wql5z3vh409n6694ga6yh3fcpwhgnnj6n6rdnrsu72q776gkxjpdv",
   "value":{"coins":18446744073709551615,
            "assets":{"` + suppliedPolicy + `.0102":7,"` + suppliedPolicy + `":1}},
   "datumHash":"` + suppliedDatum + `"}]]}`
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate/utxos",
		"application/json",
		body,
	)

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	utxos := node.transactionEvaluateUtxos
	require.Len(t, utxos, 3)
	for i, utxo := range utxos {
		assert.Equal(t, suppliedTxID, utxo.Id.Id().String())
		assert.Equal(t, uint32(i), utxo.Id.Index()) //nolint:gosec
	}

	scriptRef := utxos[0].Output.ScriptRef()
	require.NotNil(t, scriptRef)
	assert.Equal(
		t,
		suppliedPolicy,
		scriptRef.Hash().String(),
		"the reference script is the one the fixture's mint policy names",
	)
	assert.Equal(
		t,
		"addr_test1vqqszqgpqyqszqgpqyqszqgpqyqszqgpqyqszqgpqyqszqgasfzjt",
		utxos[0].Output.Address().String(),
	)

	datum := utxos[1].Output.Datum()
	require.NotNil(t, datum)
	assert.Equal(t, []byte{0x01}, datum.Cbor())

	hash := utxos[2].Output.DatumHash()
	require.NotNil(t, hash)
	assert.Equal(t, suppliedDatum, hash.String())
	assert.Equal(
		t,
		uint64(18446744073709551615),
		utxos[2].Output.Amount().Uint64(),
	)
	assets := utxos[2].Output.Assets()
	require.NotNil(t, assets)
	policy := lcommon.NewBlake2b224(mustDecodeHex(t, suppliedPolicy))
	assert.Equal(t, int64(7), assets.Asset(policy, []byte{0x01, 0x02}).Int64())
	assert.Equal(t, int64(1), assets.Asset(policy, nil).Int64())
}

func TestParseAdditionalUtxoSetRejectsMalformedEntries(t *testing.T) {
	t.Parallel()

	in := `{"txId":"` + suppliedTxID + `","index":0}`
	addr := `"address":"addr_test1wql5z3vh409n6694ga6yh3fcpwhgnnj6n6rdnrsu72q776gkxjpdv"`
	for name, entry := range map[string]string{
		"not a pair":       `[` + in + `]`,
		"short tx id":      `[{"txId":"ff","index":0},{` + addr + `,"value":{"coins":1}}]`,
		"missing index":    `[{"txId":"` + suppliedTxID + `"},{` + addr + `,"value":{"coins":1}}]`,
		"missing coins":    `[` + in + `,{` + addr + `,"value":{}}]`,
		"negative coins":   `[` + in + `,{` + addr + `,"value":{"coins":-1}}]`,
		"bad address":      `[` + in + `,{"address":"addr_test1","value":{"coins":1}}]`,
		"both datum kinds": `[` + in + `,{` + addr + `,"value":{"coins":1},"datum":"01","datumHash":"` + suppliedDatum + `"}]`,
		"short datum hash": `[` + in + `,{` + addr + `,"value":{"coins":1},"datumHash":"ee"}]`,
		"native script":    `[` + in + `,{` + addr + `,"value":{"coins":1},"script":{"native":"00"}}]`,
		"bad asset policy": `[` + in + `,{` + addr + `,"value":{"coins":1,"assets":{"aa":1}}}]`,
		"negative asset":   `[` + in + `,{` + addr + `,"value":{"coins":1,"assets":{"` + suppliedPolicy + `":-1}}}]`,
		"negative index":   `[{"txId":"` + suppliedTxID + `","index":-1},{` + addr + `,"value":{"coins":1}}]`,
		"empty datum":      `[` + in + `,{` + addr + `,"value":{"coins":1},"datum":""}]`,
		"plutus v4 script": `[` + in + `,{` + addr + `,"value":{"coins":1},"script":{"plutus:v4":"00"}}]`,
		"two languages":    `[` + in + `,{` + addr + `,"value":{"coins":1},"script":{"plutus:v1":"00","plutus:v2":"00"}}]`,
		"empty script":     `[` + in + `,{` + addr + `,"value":{"coins":1},"script":{"plutus:v2":""}}]`,
		"non-hex script":   `[` + in + `,{` + addr + `,"value":{"coins":1},"script":{"plutus:v2":"zz"}}]`,
		"short key hash":   `[` + in + `,{` + addr + `,"value":{"coins":1},"script":{"native":{"all":["aa"]}}}]`,
		"unknown clause":   `[` + in + `,{` + addr + `,"value":{"coins":1},"script":{"native":{"some":[]}}}]`,
	} {
		_, err := parseAdditionalUtxoSet(
			[]json.RawMessage{json.RawMessage(entry)},
		)
		require.ErrorIs(t, err, errInvalidAdditionalUtxo, name)
	}
}

// Ogmios decodes from the newest era down and names any transaction in the
// shared Shelley-Allegra-Mary format "Mary"; the transaction is Blockfrost's
// incompatible-era fixture.
func TestTransactionEvaluatePreAlonzoIsIncompatibleEra(t *testing.T) {
	t.Parallel()

	txCbor := mustDecodeHex(t, strings.Join([]string{
		"83a300818258200ac82ea5bc0967a17d4a60e2474b01df72440673429ff89b2802d3bd2a38ec3e0101828258",
		"3900e2fbc47df26fcd065c074c451e792599ea8fc159f76163ca4c2b520b58adbef896164ee7456ccb4eaa96",
		"5a87a602b0e3b2825d7b4ee789b01a000f4240825839003c77cd7f3c07b3b0ba72044848592d2e5687569ad2",
		"5b93a926392f5e83892080b40900e146e1c68f12ef6811773bd8740196cd211f3211de1af9b0595d021a0002",
		"c5bda10081825820da818bbf3a082945884681d062147ca7dc3111d87fab415268749124a3ed1d3158405",
		"9ca300a7d38abf454482a57281acdbbaab740b868978131f36117a224e6ba2be5248da0205296d7a8211506",
		"d6430a2873c201831e326e5db68ac9e1403e520ef6",
	}, ""))
	evaluator := &stubEvaluator{}
	adapter := &NodeAdapter{evaluator: evaluator}

	_, err := adapter.TransactionEvaluate(t.Context(), txCbor, nil)

	eraErr, ok := errors.AsType[*IncompatibleEraError](err)
	require.True(t, ok, "got %v", err)
	assert.Equal(t, "Mary", eraErr.Era)
	assert.Zero(t, evaluator.calls)
}

func mustDecodeHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

// Every pre-Alonzo era is refused before evaluation: Byron as an invalid
// transaction, Shelley through Mary as Ogmios's incompatible era "Mary".
func TestPreAlonzoEvaluationError(t *testing.T) {
	t.Parallel()
	require.ErrorIs(
		t, preAlonzoEvaluationError(gledger.TxTypeByron), ErrInvalidTransaction,
	)
	for _, txType := range []uint{
		gledger.TxTypeShelley, gledger.TxTypeAllegra, gledger.TxTypeMary,
	} {
		eraErr, ok := errors.AsType[*IncompatibleEraError](
			preAlonzoEvaluationError(txType),
		)
		require.True(t, ok, "tx type %d", txType)
		assert.Equal(t, "Mary", eraErr.Era)
	}
	for _, txType := range []uint{
		gledger.TxTypeAlonzo, gledger.TxTypeBabbage, gledger.TxTypeConway,
	} {
		require.NoError(t, preAlonzoEvaluationError(txType), "tx type %d", txType)
	}
}

// An Ogmios native script becomes the ledger's native script: every clause
// kind maps to its CBOR tag, checked against hand-encoded bytes.
func TestParseAdditionalUtxoNativeScript(t *testing.T) {
	t.Parallel()
	keyHash := strings.Repeat("ab", lcommon.Blake2b224Size)
	entry := `[{"txId":"` + suppliedTxID + `","index":0},` +
		`{"address":"addr_test1wql5z3vh409n6694ga6yh3fcpwhgnnj6n6rdnrsu72q776gkxjpdv",` +
		`"value":{"coins":1},"script":{"native":{"2":["` + keyHash + `",` +
		`{"startsAt":5},{"any":[{"expiresAt":9}]}]}}}]`
	utxos, err := parseAdditionalUtxoSet([]json.RawMessage{json.RawMessage(entry)})
	require.NoError(t, err)
	require.Len(t, utxos, 1)

	// [3, 2, [[0, keyHash], [4, 5], [2, [[5, 9]]]]]
	native := mustDecodeHex(t, "830302838200581c"+keyHash+"820405820281820509")
	want := lcommon.Blake2b224Hash(append([]byte{0x00}, native...))
	scriptRef := utxos[0].Output.ScriptRef()
	require.NotNil(t, scriptRef)
	assert.Equal(t, want.String(), scriptRef.Hash().String())
}

// Ogmios also accepts an output address in base16.
func TestParseAdditionalUtxoBase16Address(t *testing.T) {
	t.Parallel()
	addrHex := "60" + strings.Repeat("00", lcommon.Blake2b224Size)
	entry := `[{"txId":"` + suppliedTxID + `","index":0},` +
		`{"address":"` + addrHex + `","value":{"coins":1}}]`
	utxos, err := parseAdditionalUtxoSet([]json.RawMessage{json.RawMessage(entry)})
	require.NoError(t, err)
	addrBytes, err := utxos[0].Output.Address().Bytes()
	require.NoError(t, err)
	assert.Equal(t, addrHex, hex.EncodeToString(addrBytes))
}

// "P" and "P." name the same asset, and Ogmios sums a repeated asset's
// quantities.
func TestParseAdditionalUtxoSumsRepeatedAsset(t *testing.T) {
	t.Parallel()
	entry := `[{"txId":"` + suppliedTxID + `","index":0},` +
		`{"address":"addr_test1wql5z3vh409n6694ga6yh3fcpwhgnnj6n6rdnrsu72q776gkxjpdv",` +
		`"value":{"coins":1,"assets":{"` + suppliedPolicy + `":1,"` +
		suppliedPolicy + `.":2}}}]`
	utxos, err := parseAdditionalUtxoSet([]json.RawMessage{json.RawMessage(entry)})
	require.NoError(t, err)
	policy := lcommon.NewBlake2b224(mustDecodeHex(t, suppliedPolicy))
	assert.Equal(
		t,
		int64(3),
		utxos[0].Output.Assets().Asset(policy, nil).Int64(),
	)
}
