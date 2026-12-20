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
	"testing"

	"github.com/stretchr/testify/require"
)

// vectorVerificationKey is the verification key of a vector signer's signing
// key, which must be the canonical key the vector records.
func vectorVerificationKey(
	t *testing.T,
	signingKey, canonical string,
) *SnarkVerificationKey {
	t.Helper()
	sk, err := SnarkSigningKeyFromBytes(mustHex(t, signingKey))
	require.NoError(t, err)
	vk := sk.VerificationKey()
	require.Equal(t, mustHex(t, canonical), vk.Bytes())
	return vk
}

func vectorParties(
	t *testing.T,
	reg *snarkVectorRegistration,
) []SnarkRegistrationParty {
	t.Helper()
	parties := make([]SnarkRegistrationParty, len(reg.Signers))
	for i, s := range reg.Signers {
		vk := vectorVerificationKey(t, s.SigningKey, s.VKCanon)
		parties[i] = SnarkRegistrationParty{
			Stake:                s.Stake,
			BLSVerificationKey:   mustHex(t, s.BLSVK),
			SnarkVerificationKey: vk,
		}
	}
	return parties
}

func TestSnarkAggregateVerificationKeyMatchesReference(t *testing.T) {
	t.Parallel()
	vectors := loadSnarkVectors(t)
	require.NotEmpty(t, vectors.Registrations)
	for _, r := range vectors.Registrations {
		reg, err := NewSnarkClosedRegistration(
			vectorParties(t, &r),
			ProtocolParameters{K: r.K, M: r.M, PhiF: r.PhiF},
		)
		require.NoError(t, err)
		require.Equal(t, r.AVKHex, reg.AggregateVerificationKey(), "phi_f %v", r.PhiF)
	}
}

func TestSnarkLotteryTargetsMatchReference(t *testing.T) {
	t.Parallel()
	for _, r := range loadSnarkVectors(t).Registrations {
		reg, err := NewSnarkClosedRegistration(
			vectorParties(t, &r),
			ProtocolParameters{K: r.K, M: r.M, PhiF: r.PhiF},
		)
		require.NoError(t, err)
		for _, s := range r.Signers {
			vk := vectorVerificationKey(t, s.SigningKey, s.VKCanon)
			_, target, ok := reg.SignerIndex(vk)
			require.True(t, ok)
			require.Equal(t, s.Target, frToLE(&target),
				"phi_f %v stake %d", r.PhiF, s.Stake)
		}
	}
}

func TestSnarkRegistrationIgnoresSignersWithoutSnarkKey(t *testing.T) {
	t.Parallel()
	r := loadSnarkVectors(t).Registrations[0]
	parties := vectorParties(t, &r)
	params := ProtocolParameters{K: r.K, M: r.M, PhiF: r.PhiF}
	want, err := NewSnarkClosedRegistration(parties, params)
	require.NoError(t, err)
	withBare := append(
		[]SnarkRegistrationParty{{Stake: 9999, BLSVerificationKey: make([]byte, 96)}},
		parties...,
	)
	got, err := NewSnarkClosedRegistration(withBare, params)
	require.NoError(t, err)
	require.Equal(t, want.AggregateVerificationKey(), got.AggregateVerificationKey())
	_, err = NewSnarkClosedRegistration(withBare[:1], params)
	require.Error(t, err)
}

func TestSnarkRegistrationSignerIndexIsLeafPosition(t *testing.T) {
	t.Parallel()
	r := loadSnarkVectors(t).Registrations[0]
	reg, err := NewSnarkClosedRegistration(
		vectorParties(t, &r),
		ProtocolParameters{K: r.K, M: r.M, PhiF: r.PhiF},
	)
	require.NoError(t, err)
	for _, s := range r.Signers {
		for _, g := range s.Signatures {
			if g.Signature == nil || g.Signature.Snark == nil {
				continue
			}
			vk := vectorVerificationKey(t, s.SigningKey, s.VKCanon)
			idx, _, ok := reg.SignerIndex(vk)
			require.True(t, ok)
			require.Equal(t, g.Signature.Snark.SignerIndex, idx)
		}
	}
}
