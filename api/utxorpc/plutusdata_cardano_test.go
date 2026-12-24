// Copyright 2025 Blink Labs Software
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

package utxorpc

import (
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	pdata "github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
	cardano "github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
)

func TestPlutusDataToCardano_IntegerInt64(t *testing.T) {
	t.Parallel()

	pd := pdata.NewInteger(big.NewInt(-42))
	proto, err := plutusDataToCardano(pd)
	require.NoError(t, err)
	require.NotNil(t, proto)
	intv, ok := proto.GetPlutusData().(*cardano.PlutusData_BigInt)
	require.True(t, ok)
	iv, ok := intv.BigInt.GetBigInt().(*cardano.BigInt_Int)
	require.True(t, ok)
	require.Equal(t, int64(-42), iv.Int)
}

func TestPlutusDataToCardano_IntegerBigUInt(t *testing.T) {
	t.Parallel()

	b := new(big.Int).Lsh(big.NewInt(1), 70) // > int64
	pd := pdata.NewInteger(b)
	proto, err := plutusDataToCardano(pd)
	require.NoError(t, err)
	require.NotNil(t, proto)
	intv, ok := proto.GetPlutusData().(*cardano.PlutusData_BigInt)
	require.True(t, ok)
	uv, ok := intv.BigInt.GetBigInt().(*cardano.BigInt_BigUInt)
	require.True(t, ok)
	require.Equal(t, b.Bytes(), uv.BigUInt)
}

func TestPlutusDataToCardano_ByteString(t *testing.T) {
	t.Parallel()

	pd := pdata.NewByteString([]byte{0xab, 0xcd})
	proto, err := plutusDataToCardano(pd)
	require.NoError(t, err)
	require.NotNil(t, proto)
	bs, ok := proto.GetPlutusData().(*cardano.PlutusData_BoundedBytes)
	require.True(t, ok)
	require.Equal(t, []byte{0xab, 0xcd}, bs.BoundedBytes)
}

func TestPlutusDataToCardano_ConstrAndList(t *testing.T) {
	t.Parallel()

	inner := pdata.NewList(pdata.NewInteger(big.NewInt(7)))
	pd := pdata.NewConstr(0, inner)
	proto, err := plutusDataToCardano(pd)
	require.NoError(t, err)
	require.NotNil(t, proto)
	cv, ok := proto.GetPlutusData().(*cardano.PlutusData_Constr)
	require.True(t, ok)
	require.Equal(t, uint32(121), cv.Constr.Tag)
	require.Len(t, cv.Constr.Fields, 1)
	arr, ok := cv.Constr.Fields[0].GetPlutusData().(*cardano.PlutusData_Array)
	require.True(t, ok)
	require.Len(t, arr.Array.Items, 1)
}

func TestPlutusDataToCardano_Map(t *testing.T) {
	t.Parallel()

	pd := pdata.NewMap(
		[][2]pdata.PlutusData{
			{pdata.NewInteger(big.NewInt(1)), pdata.NewByteString([]byte{9})},
		},
	)
	proto, err := plutusDataToCardano(pd)
	require.NoError(t, err)
	mv, ok := proto.GetPlutusData().(*cardano.PlutusData_Map)
	require.True(t, ok)
	require.Len(t, mv.Map.Pairs, 1)
}

func TestPlutusDataToCardano_ConstrLargeTagUsesAnyConstructor(t *testing.T) {
	t.Parallel()

	pd := pdata.NewConstrFromBigInt(
		big.NewInt(200),
		pdata.NewInteger(big.NewInt(0)),
	)
	proto, err := plutusDataToCardano(pd)
	require.NoError(t, err)
	cv, ok := proto.GetPlutusData().(*cardano.PlutusData_Constr)
	require.True(t, ok)
	require.Equal(t, uint32(102), cv.Constr.Tag)
	require.Equal(t, uint64(200), cv.Constr.AnyConstructor)
}

func TestPlutusDataToCardanoChecked_ConstrTag127UsesTag(t *testing.T) {
	t.Parallel()

	pd := pdata.NewConstrFromBigInt(big.NewInt(127))
	proto, err := plutusDataToCardanoChecked(pd)
	require.NoError(t, err)
	require.NotNil(t, proto)
	cv, ok := proto.GetPlutusData().(*cardano.PlutusData_Constr)
	require.True(t, ok)
	require.Equal(t, uint32(1400), cv.Constr.Tag)
	require.Equal(t, uint64(0), cv.Constr.AnyConstructor)
}

func TestPlutusDataToCardanoChecked_ConstrTag128UsesAnyConstructor(
	t *testing.T,
) {
	t.Parallel()

	pd := pdata.NewConstrFromBigInt(big.NewInt(128))
	proto, err := plutusDataToCardanoChecked(pd)
	require.NoError(t, err)
	require.NotNil(t, proto)
	cv, ok := proto.GetPlutusData().(*cardano.PlutusData_Constr)
	require.True(t, ok)
	require.Equal(t, uint32(102), cv.Constr.Tag)
	require.Equal(t, uint64(128), cv.Constr.AnyConstructor)
}

func TestPlutusDataToCardano_ConstrMaxTagUsesAnyConstructor(t *testing.T) {
	t.Parallel()

	pd := pdata.NewConstrFromBigInt(new(big.Int).SetUint64(^uint64(0)))
	proto, err := plutusDataToCardano(pd)
	require.NoError(t, err)
	require.NotNil(t, proto)
	cv, ok := proto.GetPlutusData().(*cardano.PlutusData_Constr)
	require.True(t, ok)
	require.Equal(t, uint32(102), cv.Constr.Tag)
	require.Equal(t, ^uint64(0), cv.Constr.AnyConstructor)
}

func TestPlutusDataToCardano_ConstrAboveMaxTagRejected(t *testing.T) {
	t.Parallel()

	tag := new(big.Int).Lsh(big.NewInt(1), 64)
	pd := pdata.NewConstrFromBigInt(tag)
	proto, err := plutusDataToCardano(pd)
	require.Nil(t, proto)
	require.Error(t, err)
	_, err = plutusDataToCardanoChecked(pd)
	require.EqualError(
		t,
		err,
		"constructor tag 18446744073709551616 is outside the Word64 CBOR range",
	)
}

func TestPlutusDataToCardano_ConstrNilTagIsConstructorZero(t *testing.T) {
	t.Parallel()

	pd := &pdata.Constr{}
	proto, err := plutusDataToCardano(pd)
	require.NoError(t, err)
	require.NotNil(t, proto)
	cv, ok := proto.GetPlutusData().(*cardano.PlutusData_Constr)
	require.True(t, ok)
	require.Equal(t, uint32(121), cv.Constr.Tag)
	require.Equal(t, uint64(0), cv.Constr.AnyConstructor)
}

func TestPlutusDataToCardano_ConstrNegativeTagRejected(t *testing.T) {
	t.Parallel()

	pd := pdata.NewConstrFromBigInt(big.NewInt(-1))
	proto, err := plutusDataToCardano(pd)
	require.Nil(t, proto)
	require.Error(t, err)
	_, err = plutusDataToCardanoChecked(pd)
	require.EqualError(
		t,
		err,
		"constructor tag -1 is outside the Word64 CBOR range",
	)
}

func TestPlutusDataToCardanoChecked_PropagatesNestedTagErrors(t *testing.T) {
	t.Parallel()

	bad := pdata.NewConstrFromBigInt(new(big.Int).Lsh(big.NewInt(1), 64))
	nestedBad := pdata.NewConstrFromBigInt(big.NewInt(0), bad)
	cases := map[string]pdata.PlutusData{
		"constructor field": nestedBad,
		"map key": pdata.NewMap([][2]pdata.PlutusData{{
			nestedBad,
			pdata.NewInteger(big.NewInt(0)),
		}}),
		"map value": pdata.NewMap([][2]pdata.PlutusData{{
			pdata.NewInteger(big.NewInt(0)),
			nestedBad,
		}}),
		"list item": pdata.NewList(nestedBad),
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			proto, err := plutusDataToCardano(input)
			require.Nil(t, proto)
			require.Error(t, err)
			_, err = plutusDataToCardanoChecked(input)
			require.EqualError(
				t,
				err,
				"constructor tag 18446744073709551616 is outside the Word64 CBOR range",
			)
		})
	}
}

func TestPlutusDatumCBORToCardano_Integer(t *testing.T) {
	t.Parallel()

	raw, err := pdata.Encode(pdata.NewInteger(big.NewInt(42)))
	require.NoError(t, err)
	proto, err := plutusDatumCBORToCardano(raw)
	require.NoError(t, err)
	require.NotNil(t, proto)
	intv, ok := proto.GetPlutusData().(*cardano.PlutusData_BigInt)
	require.True(t, ok)
	iv, ok := intv.BigInt.GetBigInt().(*cardano.BigInt_Int)
	require.True(t, ok)
	require.Equal(t, int64(42), iv.Int)
}

func TestPlutusDatumCBORToCardano_EmptyRaw(t *testing.T) {
	t.Parallel()

	proto, err := plutusDatumCBORToCardano(nil)
	require.NoError(t, err)
	require.Nil(t, proto)
}

func TestPlutusDatumCBORToCardano_NestedInvalidConstructorTag(t *testing.T) {
	t.Parallel()

	// The decoder rejects invalid constructor alternatives before conversion.
	raw := []byte{
		0xd8, 0x79, // constructor 0
		0x81,       // one field
		0xd8, 0x66, // constructor 102
		0x82, // [alternative, fields]
		0x20, // negative integer -1: invalid alternative
		0x80, // empty fields
	}

	proto, err := plutusDatumCBORToCardano(raw)
	require.Nil(t, proto)
	require.EqualError(
		t,
		err,
		"decode plutus data: failed to decode CBOR: expected CBOR type 0x00",
	)
}

// TestRedeemerDataByKey_DecodedWitness verifies that redeemer
// Plutus data from a decoded Conway transaction is keyed identically to
// ledger evaluation (tag + index).
func TestRedeemerDataByKey_DecodedWitness(t *testing.T) {
	t.Parallel()

	txHash := make([]byte, 32)
	txHash[0] = 0x3a

	bodyMap := map[uint]any{
		0: cbor.Tag{
			Number:  258,
			Content: []any{[]any{txHash, uint64(0)}},
		},
		1: []any{[]any{append([]byte{0x61}, make([]byte, 28)...), uint64(1000000)}},
		2: uint64(200000),
	}

	exData := pdata.NewByteString([]byte{0x01, 0x02, 0x03})
	exCbor, err := pdata.Encode(exData)
	require.NoError(t, err)

	redeemerKeyCbor, err := cbor.Encode([]uint64{0, 0})
	require.NoError(t, err)

	// Embed Plutus CBOR as RawMessage so the array holds the datum as a
	// single CBOR item (not an extra byte-string wrapping Encode output).
	redeemerValCbor, err := cbor.Encode(
		[]any{
			cbor.RawMessage(exCbor),
			[]any{uint64(1_000_000), uint64(50_000_000)},
		},
	)
	require.NoError(t, err)

	redeemerMapCbor := []byte{0xa1}
	redeemerMapCbor = append(redeemerMapCbor, redeemerKeyCbor...)
	redeemerMapCbor = append(redeemerMapCbor, redeemerValCbor...)

	witnessSetCbor := []byte{0xa1, 0x05}
	witnessSetCbor = append(witnessSetCbor, redeemerMapCbor...)

	bodyCbor, err := cbor.Encode(bodyMap)
	require.NoError(t, err)

	txCbor := []byte{0x84}
	txCbor = append(txCbor, bodyCbor...)
	txCbor = append(txCbor, witnessSetCbor...)
	txCbor = append(txCbor, 0xF5)
	txCbor = append(txCbor, 0xF6)

	tx, err := conway.NewConwayTransactionFromCbor(txCbor)
	require.NoError(t, err)

	m := redeemerDataByKey(tx)
	key := lcommon.RedeemerKey{
		Tag:   lcommon.RedeemerTagSpend,
		Index: 0,
	}
	datum, ok := m[key]
	require.True(t, ok)
	require.Equal(t, exCbor, datum.Cbor())
	got := datum.Data
	bs, ok := got.(*pdata.ByteString)
	require.True(t, ok)
	require.Equal(t, []byte{0x01, 0x02, 0x03}, bs.Inner)

	proto, err := plutusDataToCardano(got)
	require.NoError(t, err)
	pay, ok := proto.GetPlutusData().(*cardano.PlutusData_BoundedBytes)
	require.True(t, ok)
	require.Equal(t, []byte{0x01, 0x02, 0x03}, pay.BoundedBytes)
}

func TestPlutusDataToCardano_IntegerBoundaries(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		value     string
		kind      string
		magnitude string
	}{
		{"negative_int64_min", "-9223372036854775808", "int", ""},
		{"negative_below_int64", "-9223372036854775809", "negative", "8000000000000000"},
		{"negative_uint64_edge", "-18446744073709551616", "negative", "ffffffffffffffff"},
		{"negative_beyond_uint64", "-18446744073709551617", "negative", "010000000000000000"},
		{"negative_large", "-1180591620717411303424", "negative", "3fffffffffffffffff"},
		{"zero", "0", "int", ""},
		{"positive_int64_max", "9223372036854775807", "int", ""},
		{"positive_above_int64", "9223372036854775808", "positive", "8000000000000000"},
		{"positive_large", "1180591620717411303424", "positive", "400000000000000000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, ok := new(big.Int).SetString(tc.value, 10)
			require.True(t, ok)
			pd := &pdata.Integer{Inner: value}
			projected, err := plutusDataToCardano(pd)
			require.NoError(t, err)
			require.NotNil(t, projected)
			integer := projected.GetBigInt()
			require.NotNil(t, integer)
			require.Equal(
				t,
				tc.value,
				value.String(),
				"projection must not mutate its input",
			)
			if tc.kind == "int" {
				native, ok := integer.BigInt.(*cardano.BigInt_Int)
				require.True(t, ok)
				require.Equal(t, value.Int64(), native.Int)
				return
			}
			want, err := hex.DecodeString(tc.magnitude)
			require.NoError(t, err)
			if tc.kind == "negative" {
				negative, ok := integer.BigInt.(*cardano.BigInt_BigNInt)
				require.True(t, ok)
				require.Equal(
					t,
					want,
					negative.BigNInt,
					"negative Plutus integers must retain CBOR tag-3 magnitude",
				)
			} else {
				positive, ok := integer.BigInt.(*cardano.BigInt_BigUInt)
				require.True(t, ok)
				require.Equal(t, want, positive.BigUInt)
			}
		})
	}
}
