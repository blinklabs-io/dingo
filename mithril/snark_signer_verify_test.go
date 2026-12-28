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
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/kes"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	snarkTestStake = 4200
	snarkTestEpoch = 77
)

// snarkRegisteredSigner is a pool's Lagrange registration made by the
// reference procedure: a KES signature over the 64-byte Jubjub key and a
// proof of bound possession for the stake and epoch above.
func snarkRegisteredSigner(t *testing.T) AggregatorSigner {
	t.Helper()
	seed := make([]byte, ed25519.SeedSize)
	seed[0] = 9
	coldKey := ed25519.NewKeyFromSeed(seed)
	coldVKey := []byte(coldKey.Public().(ed25519.PublicKey))
	kesSecret, kesVKey, err := kes.KeyGen(kes.CardanoKesDepth, seed)
	require.NoError(t, err)
	signable := binary.BigEndian.AppendUint64(
		binary.BigEndian.AppendUint64(slices.Clone(kesVKey), 0), 0,
	)
	opCert, err := EncodeOperationalCertificate(
		kesVKey, 0, 0, ed25519.Sign(coldKey, signable), coldVKey,
	)
	require.NoError(t, err)
	key, err := NewSnarkSigningKey()
	require.NoError(t, err)
	vk := key.VerificationKey()
	encodedVK, err := vk.Encode()
	require.NoError(t, err)
	raw, err := kes.Sign(kesSecret, 0, vk.Bytes())
	require.NoError(t, err)
	signature, err := EncodeKESSignature(raw)
	require.NoError(t, err)
	pool := lcommon.Blake2b224Hash(coldVKey)
	proof, err := key.ProofOfBoundPossession(
		ProofOfBoundPossessionPrefix(snarkTestStake, snarkTestEpoch, pool),
	)
	require.NoError(t, err)
	return AggregatorSigner{
		PartyID:                       lcommon.PoolId(pool).String(),
		OperationalCertificate:        opCert,
		VerificationKeySnark:          encodedVK,
		VerificationKeySignatureSnark: signature,
		ProofOfBoundPossessionSnark:   hex.EncodeToString(proof),
	}
}

func TestVerifySignerSnarkRegistrationAcceptsBoundKey(t *testing.T) {
	t.Parallel()
	signer := snarkRegisteredSigner(t)
	vk, err := VerifySignerSnarkRegistration(signer, snarkTestStake, snarkTestEpoch)
	require.NoError(t, err)
	want, err := ParseSnarkVerificationKey(signer.VerificationKeySnark)
	require.NoError(t, err)
	assert.Equal(t, want.Bytes(), vk.Bytes())
}

func TestVerifySignerSnarkRegistrationIsEmptyWithoutKey(t *testing.T) {
	t.Parallel()
	signer := snarkRegisteredSigner(t)
	signer.VerificationKeySnark = ""
	vk, err := VerifySignerSnarkRegistration(signer, snarkTestStake, snarkTestEpoch)
	require.NoError(t, err)
	assert.Nil(t, vk)
}

func TestVerifySignerSnarkRegistrationRejectsWrongBinding(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		stake  uint64
		epoch  uint64
		mutate func(*AggregatorSigner)
	}{
		{name: "stake", stake: snarkTestStake + 1, epoch: snarkTestEpoch},
		{name: "epoch", stake: snarkTestStake, epoch: snarkTestEpoch + 1},
		{
			name: "kes signature over another key", stake: snarkTestStake,
			epoch: snarkTestEpoch,
			mutate: func(s *AggregatorSigner) {
				other := snarkRegisteredSigner(t)
				s.VerificationKeySnark = other.VerificationKeySnark
			},
		},
		{
			name: "key of another pool", stake: snarkTestStake,
			epoch: snarkTestEpoch,
			mutate: func(s *AggregatorSigner) {
				s.PartyID = lcommon.PoolId(lcommon.Blake2b224Hash(
					[]byte("another pool"),
				)).String()
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			signer := snarkRegisteredSigner(t)
			if tt.mutate != nil {
				tt.mutate(&signer)
			}
			_, err := VerifySignerSnarkRegistration(signer, tt.stake, tt.epoch)
			require.Error(t, err)
		})
	}
}

func TestClientGetStatusReadsEra(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/status" {
				http.NotFound(w, r)
				return
			}
			_, _ = io.WriteString(w, `{"mithril_era":"lagrange","cardano_era":"conway"}`)
		},
	))
	defer srv.Close()
	status, err := NewClient(srv.URL, WithAllowInsecureHTTP()).
		GetStatus(t.Context())
	require.NoError(t, err)
	assert.Equal(t, MithrilEraLagrange, status.MithrilEra)
}
