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
	"bytes"
	"encoding/hex"
	"math"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
)

func vectorSnarkSignatureBytes(
	sig *struct {
		Commitment []uint8 `json:"commitment_point"`
		Response   []uint8 `json:"response"`
		Challenge  []uint8 `json:"challenge"`
	},
) []byte {
	out := append([]byte(nil), sig.Commitment...)
	out = append(out, sig.Response...)
	return append(out, sig.Challenge...)
}

func TestSnarkSingleSignatureMatchesReference(t *testing.T) {
	t.Parallel()
	won, lost := 0, 0
	for _, r := range loadSnarkVectors(t).Registrations {
		params := ProtocolParameters{K: r.K, M: r.M, PhiF: r.PhiF}
		reg, err := NewSnarkClosedRegistration(vectorParties(t, &r), params)
		require.NoError(t, err)
		for _, s := range r.Signers {
			sk, err := SnarkSigningKeyFromBytes(mustHex(t, s.SigningKey))
			require.NoError(t, err)
			for _, g := range s.Signatures {
				if g.Signature == nil {
					continue
				}
				if g.Signature.Snark == nil {
					// The reference lost the SNARK lottery: no nonce makes
					// the signature win, so every nonce must lose.
					lost++
					for _, nonce := range []int64{1, 2, 3} {
						require.Nil(t, sk.signSnark(
							[]byte(g.Message), reg, params, big.NewInt(nonce),
						))
					}
					continue
				}
				won++
				ref := &g.Signature.Snark.Schnorr
				resp, err := scalarFromCanonicalLE(ref.Response)
				require.NoError(t, err)
				challenge, ok := frCanonicalFromLE(ref.Challenge)
				require.True(t, ok)
				nonce := recoverNonce(resp, &challenge, sk.sk)
				got := sk.signSnark([]byte(g.Message), reg, params, nonce)
				require.NotNil(t, got, "message %s", g.Message)
				require.Equal(t, vectorSnarkSignatureBytes(ref), got.Signature)
				require.Equal(t, g.Signature.Snark.SignerIndex, got.SignerIndex)
			}
		}
	}
	require.Positive(t, won)
	require.Positive(t, lost)
}

func TestSnarkSignatureEncodingMatchesReferenceLayout(t *testing.T) {
	t.Parallel()
	checked := 0
	for _, r := range loadSnarkVectors(t).Registrations {
		for _, s := range r.Signers {
			for _, g := range s.Signatures {
				if g.Signature == nil || g.LegacyHex == nil {
					continue
				}
				sig := STMSingleSignature{
					Sigma:       g.Signature.Sigma,
					Indexes:     g.Signature.Indexes,
					SignerIndex: g.Signature.SignerIndex,
				}
				if g.Signature.Snark != nil {
					sig.Snark = &SnarkSingleSignature{
						Signature: vectorSnarkSignatureBytes(
							&g.Signature.Snark.Schnorr,
						),
						SignerIndex: g.Signature.Snark.SignerIndex,
					}
				}
				require.Equal(t, *g.LegacyHex,
					hex.EncodeToString(encodeSTMSingleSignature(sig)))
				checked++
			}
		}
	}
	require.Positive(t, checked)
}

func TestSnarkSignatureEncodingWithoutSnarkIsUnchanged(t *testing.T) {
	t.Parallel()
	sig := STMSingleSignature{
		Sigma: make([]byte, 48), Indexes: []uint64{3, 9}, SignerIndex: 4,
	}
	raw := encodeSTMSingleSignature(sig)
	require.Len(t, raw, 8+2*8+48+8)
	sig.Snark = &SnarkSingleSignature{Signature: make([]byte, 96), SignerIndex: 1}
	require.Equal(t, raw, encodeSTMSingleSignature(sig)[:len(raw)])
}

// A message that is neither 32 bytes nor 64 hex digits is one the reference
// does not sign. Sixty-six hex digits decode to more bytes than the message
// buffer holds, so the length has to be checked before decoding.
func TestSignSnarkRefusesUnsupportedMessageLengths(t *testing.T) {
	t.Parallel()
	r := loadSnarkVectors(t).Registrations[0]
	params := ProtocolParameters{K: r.K, M: r.M, PhiF: r.PhiF}
	reg, err := NewSnarkClosedRegistration(vectorParties(t, &r), params)
	require.NoError(t, err)
	sk, err := SnarkSigningKeyFromBytes(mustHex(t, r.Signers[0].SigningKey))
	require.NoError(t, err)

	for _, n := range []int{0, 31, 33, 63, 65, 66, 128} {
		message := bytes.Repeat([]byte("0"), n)
		var sig *SnarkSingleSignature
		require.NotPanics(t, func() {
			sig, err = sk.SignSnark(message, reg, params)
		}, "%d-byte message", n)
		require.NoError(t, err)
		require.Nil(t, sig, "%d-byte message", n)
	}
}

func TestSignSnarkRejectsInvalidProtocolParameters(t *testing.T) {
	t.Parallel()
	r := loadSnarkVectors(t).Registrations[0]
	params := ProtocolParameters{K: r.K, M: r.M, PhiF: r.PhiF}
	reg, err := NewSnarkClosedRegistration(vectorParties(t, &r), params)
	require.NoError(t, err)
	sk, err := SnarkSigningKeyFromBytes(mustHex(t, r.Signers[0].SigningKey))
	require.NoError(t, err)

	params.M = math.MaxUint64
	_, err = sk.SignSnark(make([]byte, 32), reg, params)
	require.Error(t, err)
}
