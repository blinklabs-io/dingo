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
	"net/http"
	"strings"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// Blockfrost serves the CBOR db-sync stores per label: a one-entry map from
// the label to its value, and the deprecated cbor_metadata as bytea text.
// The values are from the Preview fixtures for label 2 and for transaction
// metadata under label 1.
func TestHandleMetadataCBORIsLabelledMap(t *testing.T) {
	t.Parallel()
	const value = "542512a00e9653fe49a44a5886202e24d77eeb998f"
	const labelled = "a102" + value

	w := serve(t, &mockNode{
		metadataCBOR: []MetadataTransactionCBORInfo{
			{TxHash: "aa", Metadata: value},
		},
		metadataCBORTotal: 1,
	}, "/api/v0/metadata/txs/labels/2/cbor")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var byLabel []map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &byLabel))
	require.Len(t, byLabel, 1)
	require.Equal(t, labelled, byLabel[0]["metadata"])
	require.Equal(t, `\x`+labelled, byLabel[0]["cbor_metadata"])

	const txValue = "a178383931396538613139323261616137363462316436363430376336663632323434653737303831323135663338356236306136323039313439a1694861707079436f696ea265696d61676573697066733a2f2f58585858595959595a5a5a5a646e616d657354657374204e465420234861707079436f696e"
	const txHash = "27076b807853e8678c35bc668661021fed758a96899e715b6af746e0be849e92"
	w = serve(t, &mockNode{
		transactionMetadataCBOR: []TransactionMetadataCBORInfo{
			{Label: "1", CBORMetadata: txValue},
		},
	}, "/api/v0/txs/"+txHash+"/metadata/cbor")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var byTx []map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &byTx))
	require.Len(t, byTx, 1)
	require.Equal(t, "a101"+txValue, byTx[0]["metadata"])
	require.Equal(t, `\xa101`+txValue, byTx[0]["cbor_metadata"])
}

// Blockfrost renders metadata JSON as db-sync's no-schema form: a byte
// string, value or key, is "0x" and its hex, and an integer of any size is a
// JSON number. The byte value is the Preview label 2 fixture.
func TestDbsyncMetadataJSON(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		cbor string
		want string
	}{
		"byte string":     {"542512a00e9653fe49a44a5886202e24d77eeb998f", `"0x2512a00e9653fe49a44a5886202e24d77eeb998f"`},
		"byte string key": {"a1420102636f6e65", `{"0x0102":"one"}`},
		"scalar at the nesting limit": {
			strings.Repeat("81", lcommon.MetadataJSONMaxNestingDepth) + "01",
			strings.Repeat("[", lcommon.MetadataJSONMaxNestingDepth) + "1" +
				strings.Repeat("]", lcommon.MetadataJSONMaxNestingDepth),
		},
		"large integer": {"1bffffffffffffffff", `18446744073709551615`},
		"text":          {"6568656c6c6f", `"hello"`},
	} {
		got, err := dbsyncMetadataJSON(mustHex(tc.cbor))
		require.NoError(t, err, name)
		// JSONEq compares numbers as float64, which would hide a rounded
		// integer, so the rendered text is compared exactly.
		require.Equal(t, tc.want, string(got), name)
	}
}
