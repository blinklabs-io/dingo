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
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// utxoEncodingCase is a stored output and the bytes cardano-node writes for
// it in a UTxO query reply.
type utxoEncodingCase struct {
	name   string
	stored string
	want   string
}

func utxoEncodingCases() []utxoEncodingCase {
	var (
		addr = "581d60" + strings.Repeat("aa", lcommon.AddressHashSize)
		p1   = "581c" + strings.Repeat("11", 28)
		p2   = "581c" + strings.Repeat("22", 28)
		hash = "5820" + strings.Repeat("dd", 32)
		// A tag 24 script reference holding a native script that requires
		// one key hash's signature.
		script      = "d818582282008200581c" + strings.Repeat("33", 28)
		inlineDatum = "8201d81842182a"
		// "b" (41 62) is shorter than "a0" (42 6130), so deterministic CBOR,
		// which sorts keys by encoded length first, puts it first; the
		// ledger sorts asset names by their bytes alone. The stored value
		// also writes policy 2 before policy 1.
		storedValue = "821a000f4240a2" + p2 + "a2416201426130" + "02" +
			p1 + "a1416103"
		ledgerValue = "821a000f4240a2" + p1 + "a1416103" + p2 +
			"a2426130024162" + "01"
		// Byte string heads one size longer than needed. The ledger keeps
		// the address, datum hash and Plutus script as bytes and writes them
		// with minimal heads; the inline datum and the native script inside
		// a reference keep their bytes.
		longAddr = "59001d60" + strings.Repeat("aa", lcommon.AddressHashSize)
		longHash = "590020" + strings.Repeat("dd", 32)
		// The inline datum 42 in a tag 24 byte string, with long heads on
		// the option's kind and the byte string.
		longInlineDatum = "821801d818590002182a"
		// A native script whose key hash has a long head inside a reference
		// script whose own tag and byte string heads are long.
		longNativeScript = "82008200" + "59001c" + strings.Repeat("33", 28)
		longScript       = "d90018590023" + longNativeScript
		longScriptWant   = "d8185823" + longNativeScript
		// A Plutus V2 script reference whose script bytes have a long head.
		longPlutusScript = "d81848" + "8202590003" + "4e4d01"
		plutusScript     = "d81846" + "8202434e4d01"
		// A pointer address whose slot, 2^33, is out of Word32 range, and
		// the address the ledger holds for it: mkPtrNormalized
		// (Credential.hs) zeroes every pointer component.
		ptrPayment = "40" + strings.Repeat("aa", lcommon.AddressHashSize)
		badPtrAddr = "5824" + ptrPayment + "a080808000" + "00" + "00"
		ptrAddr    = "5820" + ptrPayment + "000000"
		// An enterprise address followed by a byte the address does not
		// consume. Before Babbage fromCborBackwardsBothAddr (Address.hs)
		// keeps only the consumed prefix.
		trailingAddr = "581e" + strings.TrimPrefix(addr, "581d") + "ff"
	)
	return []utxoEncodingCase{
		{
			name:   "map form with tokens",
			stored: "a200" + addr + "01" + storedValue,
			want:   "82" + addr + ledgerValue,
		},
		{
			name:   "map form with datum hash",
			stored: "a300" + addr + "011a000f4240028200" + hash,
			want:   "83" + addr + "1a000f4240" + hash,
		},
		{
			name:   "map form with tokens and datum hash",
			stored: "a300" + addr + "01" + storedValue + "028200" + hash,
			want:   "83" + addr + ledgerValue + hash,
		},
		{
			name:   "array with tokens in transaction order",
			stored: "82" + addr + storedValue,
			want:   "82" + addr + ledgerValue,
		},
		{
			name:   "array with tokens and datum hash",
			stored: "83" + addr + storedValue + hash,
			want:   "83" + addr + ledgerValue + hash,
		},
		{
			name:   "map form with inline datum and tokens",
			stored: "a300" + addr + "01" + storedValue + "02" + inlineDatum,
			want:   "a300" + addr + "01" + ledgerValue + "02" + inlineDatum,
		},
		{
			name:   "map form with reference script",
			stored: "a300" + addr + "011a000f424003" + script,
			want:   "a300" + addr + "011a000f424003" + script,
		},
		{
			name:   "array with long address and datum hash heads",
			stored: "83" + longAddr + "1a000f4240" + longHash,
			want:   "83" + addr + "1a000f4240" + hash,
		},
		{
			name:   "map form with long address and datum hash heads",
			stored: "a300" + longAddr + "011a000f4240028200" + longHash,
			want:   "83" + addr + "1a000f4240" + hash,
		},
		{
			name: "map form with long inline datum and script heads",
			stored: "a400" + longAddr + "011a000f424002" + longInlineDatum +
				"03" + longScript,
			want: "a400" + addr + "011a000f424002" + inlineDatum + "03" +
				longScriptWant,
		},
		{
			name:   "map form with long plutus script head",
			stored: "a300" + longAddr + "011a000f424003" + longPlutusScript,
			want:   "a300" + addr + "011a000f424003" + plutusScript,
		},
		{
			name:   "map form with out-of-range pointer",
			stored: "a200" + badPtrAddr + "011a000f4240",
			want:   "82" + ptrAddr + "1a000f4240",
		},
		{
			name:   "map form with out-of-range pointer and inline datum",
			stored: "a300" + badPtrAddr + "011a000f424002" + inlineDatum,
			want:   "a300" + ptrAddr + "011a000f424002" + inlineDatum,
		},
		{
			name:   "array with out-of-range pointer",
			stored: "82" + badPtrAddr + "1a000f4240",
			want:   "82" + ptrAddr + "1a000f4240",
		},
		{
			name:   "array with trailing address bytes",
			stored: "82" + trailingAddr + "1a000f4240",
			want:   "82" + addr + "1a000f4240",
		},
		{
			name:   "shelley output",
			stored: "82" + addr + "1a000f4240",
			want:   "82" + addr + "1a000f4240",
		},
	}
}

// seedUtxoEncodingCases stores the output of each case and returns the input
// that names it, in case order, and the addresses the outputs pay to.
func seedUtxoEncodingCases(
	t *testing.T,
	db *database.Database,
) ([]ledger.ShelleyTransactionInput, []lcommon.Address) {
	t.Helper()
	cases := utxoEncodingCases()
	txIns := make([]ledger.ShelleyTransactionInput, 0, len(cases))
	for i, tc := range cases {
		stored := mustHex(t, tc.stored)
		_, err := ledger.NewTransactionOutputFromCbor(stored)
		require.NoError(t, err, tc.name)
		txID := bytes.Repeat([]byte{byte(0x70 + i)}, 32)
		fxSeedOutput(t, db, txID, 0, 100, stored)
		txIn, err := ledger.NewShelleyTransactionInput(
			hex.EncodeToString(txID), 0,
		)
		require.NoError(t, err)
		txIns = append(txIns, txIn)
	}
	addr, err := lcommon.NewAddressFromBytes(
		mustHex(t, "60"+strings.Repeat("aa", lcommon.AddressHashSize)),
	)
	require.NoError(t, err)
	ptrAddr, err := lcommon.NewAddressFromBytes(
		mustHex(t, "40"+strings.Repeat("aa", lcommon.AddressHashSize)+"000000"),
	)
	require.NoError(t, err)
	return txIns, []lcommon.Address{addr, ptrAddr}
}

// UTxO query replies write every output as the ledger serializes it from its
// UTxO state, whatever form the transaction or a snapshot import stored: the
// legacy array without an inline datum or reference script, the map
// otherwise, and the multi-asset value in the ledger map's key order.
func TestUtxoQueriesWriteLedgerOutputSerialization(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	cases := utxoEncodingCases()
	txIns, addrs := seedUtxoEncodingCases(t, db)
	ls := newPoolDistr2Ledger(t, db)

	replies := map[string]*olocalstatequery.BlockQuery{
		"GetUTxOWhole": utxoWholeQuery(),
		"GetUTxOByTxIn": shelleyBlockQuery(
			&olocalstatequery.ShelleyUtxoByTxinQuery{
				Type:  olocalstatequery.QueryTypeShelleyUtxoByTxin,
				TxIns: txIns,
			},
		),
		"GetUTxOByAddress": shelleyBlockQuery(
			&olocalstatequery.ShelleyUtxoByAddressQuery{
				Type:  olocalstatequery.QueryTypeShelleyUtxoByAddress,
				Addrs: addrs,
			},
		),
	}
	for query, q := range replies {
		got, err := ls.Query(t.Context(), q, QueryPoint{})
		require.NoError(t, err, query)
		var wire []map[olocalstatequery.UtxoId]cbor.RawMessage
		_, err = cbor.Decode(encodeReply(t, got), &wire)
		require.NoError(t, err, query)
		require.Len(t, wire, 1, query)
		require.Len(t, wire[0], len(cases), query)
		for i, tc := range cases {
			id := olocalstatequery.UtxoId{Hash: txIns[i].Id()}
			assert.Equal(
				t, tc.want, hex.EncodeToString(wire[0][id]),
				"%s: %s", query, tc.name,
			)
		}
	}
}

// outputContent is what a client reads from an output, whatever its encoding.
type outputContent struct {
	address, amount, assets, datumHash, datum, script string
}

func outputContentOf(
	t *testing.T,
	out lcommon.TransactionOutput,
) outputContent {
	t.Helper()
	ret := outputContent{
		address: out.Address().String(),
		amount:  out.Amount().String(),
	}
	if assets := out.Assets(); assets != nil && assets.PolicyCount() > 0 {
		encoded, err := assets.MarshalCBOR()
		require.NoError(t, err)
		ret.assets = hex.EncodeToString(encoded)
	}
	if hash := out.DatumHash(); hash != nil {
		ret.datumHash = hash.String()
	}
	if datum := out.Datum(); datum != nil {
		encoded, err := datum.MarshalCBOR()
		require.NoError(t, err)
		ret.datum = hex.EncodeToString(encoded)
	}
	if script := out.ScriptRef(); script != nil {
		ret.script = fmt.Sprintf("%T %x", script, script.RawScriptBytes())
	}
	return ret
}

// A reply's encoding normalizes what the transaction stored, such as a pointer
// address out of range. DecodedUtxosQuery skips that encoding, so its outputs
// must still say the same as the reply's.
func TestDecodedUtxosSayWhatTheRepliesSay(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	txIns, addrs := seedUtxoEncodingCases(t, db)
	byronAddr, err := lcommon.NewAddress(
		"Ae2tdPwUPEZKQuZh2UndEoTKEakMYHGNjJVYmNZgJk2qqgHouxDsA5oT83n",
	)
	require.NoError(t, err)
	byronOut, err := cbor.Encode([]any{
		cbor.RawMessage(mustAddressBytes(t, byronAddr)), uint64(2_000_000),
	})
	require.NoError(t, err)
	byronID := bytes.Repeat([]byte{0xB1}, 32)
	fxSeedOutput(t, db, byronID, 1, 100, byronOut)
	byronIn, err := ledger.NewShelleyTransactionInput(
		hex.EncodeToString(byronID), 1,
	)
	require.NoError(t, err)
	txIns = append(txIns, byronIn)
	addrs = append(addrs, byronAddr)
	ls := newPoolDistr2Ledger(t, db)

	for name, query := range map[string]any{
		"GetUTxOWhole":  &olocalstatequery.ShelleyUtxoWholeQuery{},
		"GetUTxOByTxIn": &olocalstatequery.ShelleyUtxoByTxinQuery{TxIns: txIns},
		"GetUTxOByAddress": &olocalstatequery.ShelleyUtxoByAddressQuery{
			Addrs: addrs,
		},
	} {
		reply, err := ls.Query(
			t.Context(), shelleyBlockQuery(query), QueryPoint{},
		)
		require.NoError(t, err, name)
		var wire []map[olocalstatequery.UtxoId]cbor.RawMessage
		_, err = cbor.Decode(encodeReply(t, reply), &wire)
		require.NoError(t, err, name)
		require.Len(t, wire, 1, name)
		require.Len(t, wire[0], len(txIns), name)
		want := make(map[olocalstatequery.UtxoId]outputContent, len(txIns))
		for id, raw := range wire[0] {
			out, err := ledger.NewTransactionOutputFromCbor(raw)
			require.NoError(t, err, name)
			want[id] = outputContentOf(t, out)
		}

		answer, err := ls.Query(
			t.Context(), &DecodedUtxosQuery{Query: query}, QueryPoint{},
		)
		require.NoError(t, err, name)
		utxos, ok := answer.([]lcommon.Utxo)
		require.True(t, ok, "%s answered %T", name, answer)
		require.Len(t, utxos, len(txIns), name)
		got := make(map[olocalstatequery.UtxoId]outputContent, len(txIns))
		for _, utxo := range utxos {
			got[olocalstatequery.UtxoId{
				Hash: utxo.Id.Id(), Idx: int(utxo.Id.Index()),
			}] = outputContentOf(t, utxo.Output)
		}
		assert.Equal(t, want, got, name)
	}
}
