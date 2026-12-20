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

package mithril

import (
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
	"github.com/stretchr/testify/require"
)

func TestSnarkHashToCurveMatchesReference(t *testing.T) {
	t.Parallel()
	vectors := loadSnarkVectors(t)
	require.NotEmpty(t, vectors.HashToCurve)
	for _, v := range vectors.HashToCurve {
		in := make([]fr.Element, len(v.Inputs))
		for i, s := range v.Inputs {
			in[i] = frFromHexLE(t, s)
		}
		require.Equal(t, v.Point, hex.EncodeToString(jubjubEncode(hashToJubjub(in))),
			"hash to curve over %d inputs", len(in))
	}
}

func TestSnarkMessageMatchesReference(t *testing.T) {
	t.Parallel()
	v := loadSnarkVectors(t).Message
	root := make([]byte, 32)
	msg, err := buildSnarkMessage(root, []byte(v.Message))
	require.NoError(t, err)
	require.Equal(t, v.Element, frToLE(&msg[1]))
	// A 32-byte message and its hex form name the same element.
	raw, err := buildSnarkMessage(root, mustHex(t, v.Message))
	require.NoError(t, err)
	require.Equal(t, msg, raw)
	_, err = buildSnarkMessage(root, []byte("short"))
	require.Error(t, err)
	nonCanonical := make([]byte, 32)
	for i := range nonCanonical {
		nonCanonical[i] = 0xff
	}
	_, err = buildSnarkMessage(nonCanonical, raw32(t, v.Message))
	require.Error(t, err)
}

func raw32(t *testing.T, s string) []byte {
	t.Helper()
	b := mustHex(t, s)
	require.Len(t, b, 32)
	return b
}

func TestSnarkSchnorrMatchesReference(t *testing.T) {
	t.Parallel()
	v := loadSnarkVectors(t).Schnorr
	sk, err := SnarkSigningKeyFromBytes(mustHex(t, v.SigningKey))
	require.NoError(t, err)
	vk := sk.VerificationKey()
	require.Equal(t, v.VKCanon, hex.EncodeToString(vk.Bytes()))
	encoded, err := vk.Encode()
	require.NoError(t, err)
	require.Equal(t, v.VKJSONHex, encoded)
	parsed, err := ParseSnarkVerificationKey(encoded)
	require.NoError(t, err)
	require.Equal(t, vk.Bytes(), parsed.Bytes())

	root := frFromHexLE(t, v.MsgRoot)
	msg, err := buildSnarkMessage(frToLE(&root), []byte(v.MsgMessage))
	require.NoError(t, err)

	wantUnique := mustHex(t, v.Unique)
	response, ok := scalarFromCanonicalLEForTest(wantUnique[32:64])
	require.True(t, ok)
	challenge := frFromHexLE(t, v.Unique[128:])
	nonce := recoverNonce(response, &challenge, sk.sk)
	require.Equal(t, wantUnique, sk.signUnique(msg, nonce).Bytes())

	wantStandard := mustHex(t, v.Standard)
	response, ok = scalarFromCanonicalLEForTest(wantStandard[:32])
	require.True(t, ok)
	challenge = frFromHexLE(t, v.Standard[64:])
	nonce = recoverNonce(response, &challenge, sk.sk)
	require.Equal(t, wantStandard, sk.signStandard(msg, nonce).Bytes())
	require.True(t, vk.verifyStandard(msg, sk.signStandard(msg, nonce)))
}

func scalarFromCanonicalLEForTest(b []byte) (*big.Int, bool) {
	k, err := scalarFromCanonicalLE(b)
	return k, err == nil
}

func TestSnarkProofOfBoundPossessionMatchesReference(t *testing.T) {
	t.Parallel()
	v := loadSnarkVectors(t).Schnorr
	sk, err := SnarkSigningKeyFromBytes(mustHex(t, v.SigningKey))
	require.NoError(t, err)
	var pool [28]byte
	copy(pool[:], mustHex(t, v.Pool))
	prefix := ProofOfBoundPossessionPrefix(v.Stake, v.Epoch, pool)
	require.Equal(t, v.Prefix, hex.EncodeToString(prefix[:]))

	want := mustHex(t, v.PoBPHex)
	response, ok := scalarFromCanonicalLEForTest(want[:32])
	require.True(t, ok)
	challenge := frFromHexLE(t, v.PoBPHex[64:])
	nonce := recoverNonce(response, &challenge, sk.sk)
	require.Equal(t, want, sk.proofOfBoundPossession(prefix, nonce).Bytes())

	vk := sk.VerificationKey()
	require.NoError(t, vk.VerifyProofOfBoundPossession(prefix, want))
	other := prefix
	other[0] ^= 1
	require.Error(t, vk.VerifyProofOfBoundPossession(other, want))
	bad := append([]byte(nil), want...)
	bad[40] ^= 1
	require.Error(t, vk.VerifyProofOfBoundPossession(prefix, bad))
}
