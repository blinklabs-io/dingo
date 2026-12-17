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

package ogmios

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

const testByronAddress = "Ae2tdPwUPEZ5uzkzh1o2DHECiUi3iugvnnKHRisPgRRP3CTF4KCMvy54Xd3"

func testRef(first byte, index uint32) OutputReference {
	var id lcommon.Blake2b256
	id[0] = first
	return OutputReference{Transaction: id, Index: index}
}

func refJSON(ref OutputReference) string {
	return fmt.Sprintf(`{"transaction":{"id":%q},"index":%d}`,
		ref.Transaction.String(), ref.Index)
}

func mustAddress(t *testing.T, text string) lcommon.Address {
	t.Helper()
	addr, err := lcommon.NewAddress(text)
	require.NoError(t, err)
	return addr
}

func TestUTxOReadsTheSelectionAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	shelleyAddr := mustAddress(t, testAddress)
	byronAddr := mustAddress(t, testByronAddress)
	raw, err := shelleyAddr.Bytes()
	require.NoError(t, err)
	a, b := testRef(1, 0), testRef(2, 65535)
	upper := strings.ToUpper(b.Transaction.String())
	for params, want := range map[string]UTxORequest{
		"":   {},
		`{}`: {},
		`{"outputReferences":[` + refJSON(a) + `,` + refJSON(b) + `,` +
			refJSON(a) + `]}`: {
			Selection:        UTxOByOutputReference,
			OutputReferences: []OutputReference{a, b},
		},
		`{"outputReferences":[{"transaction":{"id":"` + upper +
			`"},"index":6.5535e4}]}`: {
			Selection:        UTxOByOutputReference,
			OutputReferences: []OutputReference{b},
		},
		`{"outputReferences":[]}`: {
			Selection:        UTxOByOutputReference,
			OutputReferences: []OutputReference{},
		},
		// Output references win over addresses, and a list Ogmios cannot
		// read as references leaves the addresses to be tried.
		`{"outputReferences":[` + refJSON(a) + `],"addresses":5}`: {
			Selection:        UTxOByOutputReference,
			OutputReferences: []OutputReference{a},
		},
		`{"outputReferences":[{"index":0}],"addresses":["` +
			testByronAddress + `"]}`: {
			Selection: UTxOByAddress,
			Addresses: []lcommon.Address{byronAddr},
		},
		// Bech32 under any prefix, and base16, name the same address.
		`{"addresses":["` + testAddress + `","` +
			bech32Of(t, "anything", raw) + `","` + hex.EncodeToString(raw) +
			`"]}`: {
			Selection: UTxOByAddress,
			Addresses: []lcommon.Address{shelleyAddr},
		},
	} {
		source := &fakeLedger{}
		s := newLedgerSession(t, source)
		require.NoError(t, s.acquire(t))
		s.requireResult("queryLedgerState/utxo", params, `[]`)
		require.Equal(
			t, []UTxORequest{want}, source.state(0).utxoAsks, params,
		)
	}
}

func TestUTxORejectsWhatOgmiosCannotRead(t *testing.T) {
	t.Parallel()
	reward := testRewardAccount(t, 1).String()
	ref := testRef(1, 0)
	for params, message := range map[string]string{
		`[]`:                        "Error in $.params: parsing utxo failed, expected Object, but encountered Array",
		`"x"`:                       "Error in $.params: parsing utxo failed, expected Object, but encountered String",
		`{"x":1}`:                   "Error in $.params: empty",
		`{"outputReferences":null}`: "Error in $.params: empty",
		`{"outputReferences":[{"transaction":{"id":"ab"},"index":0}]}`: "Error in $.params: empty",
		`{"outputReferences":[{"transaction":{"id":"` +
			ref.Transaction.String() + `"},"index":65536}]}`: "Error in $.params: empty",
		`{"outputReferences":[{"transaction":{"id":"` +
			ref.Transaction.String() + `"},"index":1.5}]}`: "Error in $.params: empty",
		`{"outputReferences":[{"transaction":{"id":"` +
			ref.Transaction.String() + `"},"index":-1}]}`: "Error in $.params: empty",
		`{"outputReferences":[{"transaction":{"id":"` +
			ref.Transaction.String() + `"},"index":"0"}]}`: "Error in $.params: empty",
		`{"outputReferences":[{"transaction":{"id":"` +
			ref.Transaction.String() + `"},"index":1e1000000}]}`: "Error in $.params: empty",
		`{"addresses":["` + reward + `"]}`:    "Error in $.params: empty",
		`{"addresses":["not an address"]}`:    "Error in $.params: empty",
		`{"addresses":[5]}`:                   "Error in $.params: empty",
		`{"addresses":"` + testAddress + `"}`: "Error in $.params: empty",
	} {
		source := &fakeLedger{}
		s := newLedgerSession(t, source)
		require.NoError(t, s.acquire(t))
		got := s.call("queryLedgerState/utxo", params)
		require.Contains(
			t, got, `"message":"Invalid request: `+message+`."`, params,
		)
		require.Empty(t, source.state(0).utxoAsks, params)
	}
}

func TestUTxOIsWrittenAsOgmiosWritesIt(t *testing.T) {
	t.Parallel()
	utxos, err := parseAdditionalUtxo(json.RawMessage(fmt.Sprintf(`[{
		"transaction":{"id":%q},"index":7,"address":%q,
		"value":{"ada":{"lovelace":2000000}},
		"datum":"d87980",
		"script":{"language":"native","json":{"clause":"after","slot":10}}
	},{
		"transaction":{"id":%q},"index":0,"address":%q,
		"value":{"ada":{"lovelace":1}}
	}]`, testInputTxID, testAddress, testInputTxID, testByronAddress)))
	require.NoError(t, err)
	scripted, byron := utxos[0].Output, utxos[1].Output
	id := mustBlake2b256(t, testInputTxID)
	source := &fakeLedger{}
	s := newLedgerSession(t, source)
	require.NoError(t, s.acquire(t))
	source.state(0).utxos = []UTxO{
		{OutputReference{Transaction: id, Index: 7}, scripted},
		{OutputReference{Transaction: id, Index: 0}, byron},
	}
	s.requireResult("queryLedgerState/utxo", "", fmt.Sprintf(`[
		{"transaction":{"id":%q},"index":0,"address":%q,
		 "value":{"ada":{"lovelace":1}}},
		{"transaction":{"id":%q},"index":7,"address":%q,
		 "value":{"ada":{"lovelace":2000000}},"datum":"d87980",
		 "script":{"language":"native","cbor":"82040a",
		   "json":{"clause":"after","slot":10}}}
	]`, testInputTxID, testByronAddress, testInputTxID, testAddress))
}

func mustBlake2b256(t *testing.T, text string) lcommon.Blake2b256 {
	t.Helper()
	raw, err := hex.DecodeString(text)
	require.NoError(t, err)
	return lcommon.NewBlake2b256(raw)
}
