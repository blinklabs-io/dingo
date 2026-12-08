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

package ledger

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// cardano-node's CostModels encoder (cardano-ledger-binary encodeList and
// encodeMap) writes a list or map of more than 23 items with an
// indefinite-length head and a break, so a client decoding a Dingo reply
// byte-for-byte against cardano-node needs the same form for every real cost
// model.
func TestQueryShelleyCurrentProtocolParams_ConwayCostModelListLengthForm(
	t *testing.T,
) {
	t.Parallel()

	long := make([]int64, 24)
	for i := range long {
		long[i] = int64(i)
	}
	ls := newPoolDistr2Ledger(t, newTestDB(t))
	ls.currentEra = eras.ConwayEraDesc
	ls.currentPParams = conwayPParamsWithCostModels(map[uint][]int64{
		0: long,
		2: {1, 2, 3},
	})
	ls.publishSnapshotsLocked()

	result, err := ls.Query(
		t.Context(), inLedgerEra(t, ls, protocolParamsQuery()), QueryPoint{},
	)
	require.NoError(t, err)
	encoded, err := cbor.Encode(result)
	require.NoError(t, err)

	// Map of two languages: PlutusV1 with 24 parameters (0x00..0x17) as
	// 9f ... ff, PlutusV3 with 3 parameters as a definite 83 list.
	want, err := hex.DecodeString(
		"a2" + "00" + "9f" +
			"000102030405060708090a0b0c0d0e0f1011121314151617" + "ff" +
			"02" + "83010203",
	)
	require.NoError(t, err)
	require.True(
		t,
		bytes.Contains(encoded, want),
		"reply cost models not in ledger length form: %x",
		encoded,
	)
}
