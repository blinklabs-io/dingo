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

package signer

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/mithril"
	"github.com/blinklabs-io/gouroboros/kes"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const lagrangeStake = 1000

// boundLagrangeSigner is another pool's registration in the Lagrange era: the
// STM registration of boundSigner plus a Jubjub key, its KES signature and
// its proof of bound possession for the epoch the registration is recorded
// at. tamper, when set, receives the signer before it is returned.
func boundLagrangeSigner(
	t *testing.T,
	recordedAt uint64,
) mithril.AggregatorSigner {
	t.Helper()
	seed := make([]byte, ed25519.SeedSize)
	_, err := rand.Read(seed)
	require.NoError(t, err)
	coldKey := ed25519.NewKeyFromSeed(seed)
	coldVKey := []byte(coldKey.Public().(ed25519.PublicKey))
	kesSecret, kesVKey, err := kes.KeyGen(kes.CardanoKesDepth, seed)
	require.NoError(t, err)
	const issueNumber, startPeriod = 0, 0
	signable := binary.BigEndian.AppendUint64(
		binary.BigEndian.AppendUint64(slices.Clone(kesVKey), issueNumber),
		startPeriod,
	)
	opCert, err := mithril.EncodeOperationalCertificate(
		kesVKey, issueNumber, startPeriod,
		ed25519.Sign(coldKey, signable), coldVKey,
	)
	require.NoError(t, err)
	stmKey, err := mithril.NewSTMSigningKey()
	require.NoError(t, err)
	vk, err := stmKey.VerificationKey()
	require.NoError(t, err)
	encodedVK, err := vk.Encode()
	require.NoError(t, err)
	rawSignature, err := kes.Sign(kesSecret, 0, vk.Bytes())
	require.NoError(t, err)
	signature, err := mithril.EncodeKESSignature(rawSignature)
	require.NoError(t, err)

	snarkKey, err := mithril.NewSnarkSigningKey()
	require.NoError(t, err)
	snarkVK := snarkKey.VerificationKey()
	snarkVKEncoded, err := snarkVK.Encode()
	require.NoError(t, err)
	rawSnarkSignature, err := kes.Sign(kesSecret, 0, snarkVK.Bytes())
	require.NoError(t, err)
	snarkSignature, err := mithril.EncodeKESSignature(rawSnarkSignature)
	require.NoError(t, err)
	pool := lcommon.Blake2b224Hash(coldVKey)
	prefix := mithril.ProofOfBoundPossessionPrefix(
		lagrangeStake, recordedAt, pool,
	)
	proof, err := snarkKey.ProofOfBoundPossession(prefix)
	require.NoError(t, err)
	return mithril.AggregatorSigner{
		PartyID:                       lcommon.PoolId(pool).String(),
		VerificationKey:               encodedVK,
		VerificationKeySignature:      signature,
		OperationalCertificate:        opCert,
		VerificationKeySnark:          snarkVKEncoded,
		VerificationKeySignatureSnark: snarkSignature,
		ProofOfBoundPossessionSnark:   hex.EncodeToString(proof),
	}
}

// newEraSigner is a signer whose aggregator reports era and whose signer sets
// (the signer and three other pools each, all with equal stake) registered
// SNARK keys, as Lagrange registrations do. The ledger agrees with the
// published stakes for every epoch.
func newEraSigner(t *testing.T, era string) *testSigner {
	t.Helper()
	s := newTestSigner(t, testOptions{
		ownIsCurrent: true,
		poolStakes: func(
			_ uint64,
			pools []lcommon.PoolKeyHash,
		) ([]uint64, error) {
			out := make([]uint64, len(pools))
			for i := range out {
				out[i] = lagrangeStake
			}
			return out, nil
		},
	})
	s.stub.era = era
	build := func(registeredAt uint64) []mithril.AggregatorSigner {
		// A registration made in an epoch is recorded in the next one.
		ours, err := s.registration(registeredAt)
		require.NoError(t, err)
		s.stub.stakes[ours.PartyID] = lagrangeStake
		signers := []mithril.AggregatorSigner{ours}
		for range 3 {
			other := boundLagrangeSigner(t, registeredAt+1)
			s.stub.stakes[other.PartyID] = lagrangeStake
			signers = append(signers, other)
		}
		return signers
	}
	s.stub.current = build(testEpoch - 2)
	s.stub.next = build(testEpoch - 1)
	return s
}

func snarkClosedRegistration(
	t *testing.T,
	signers []mithril.AggregatorSigner,
	params mithril.ProtocolParameters,
) *mithril.SnarkClosedRegistration {
	t.Helper()
	var parties []mithril.SnarkRegistrationParty
	for _, signer := range signers {
		vk, err := mithril.ParseSnarkVerificationKey(signer.VerificationKeySnark)
		require.NoError(t, err)
		party, err := mithril.NewSnarkRegistrationParty(
			mithril.MithrilStakeDistributionParty{
				PartyID:         signer.PartyID,
				Stake:           lagrangeStake,
				VerificationKey: signer.VerificationKey,
			},
			vk,
		)
		require.NoError(t, err)
		parties = append(parties, party)
	}
	reg, err := mithril.NewSnarkClosedRegistration(parties, params)
	require.NoError(t, err)
	return reg
}

func stmClosedRegistration(
	t *testing.T,
	stub *stubAggregator,
	signers []mithril.AggregatorSigner,
) *mithril.STMClosedRegistration {
	t.Helper()
	var parties []mithril.MithrilStakeDistributionParty
	for _, signer := range signers {
		parties = append(parties, mithril.MithrilStakeDistributionParty{
			PartyID:         signer.PartyID,
			Stake:           stub.stakes[signer.PartyID],
			VerificationKey: signer.VerificationKey,
		})
	}
	reg, err := mithril.NewSTMClosedRegistration(parties)
	require.NoError(t, err)
	return reg
}

// requireVerifiedSnarkRegistration runs a signer in era and checks that its
// registration carries a SNARK key the aggregator can verify.
func requireVerifiedSnarkRegistration(t *testing.T, era string) {
	t.Helper()
	s := newEraSigner(t, era)
	s.start(t)

	got := testutil.RequireReceive(
		t, s.stub.registrations, testWait, "registration",
	)
	field := func(name string) string {
		v, ok := got[name].(string)
		require.True(t, ok, "registration lacks %s", name)
		return v
	}
	registered := mithril.AggregatorSigner{
		PartyID:                       field("party_id"),
		VerificationKey:               field("verification_key"),
		VerificationKeySignature:      field("verification_key_signature"),
		OperationalCertificate:        field("operational_certificate"),
		KESPeriod:                     uint64(got["kes_period"].(float64)),
		VerificationKeySnark:          field("verification_key_for_snark"),
		VerificationKeySignatureSnark: field("verification_key_signature_for_snark"),
		ProofOfBoundPossessionSnark:   field("proof_of_bound_possession_for_snark"),
	}
	// The proof binds the key to the stake and to the epoch the registration
	// is recorded at, which the registration names.
	recordedAt := uint64(got["epoch"].(float64))
	assert.Equal(t, uint64(testEpoch+1), recordedAt)
	vk, err := mithril.VerifySignerSnarkRegistration(
		registered, lagrangeStake, recordedAt,
	)
	require.NoError(t, err)
	key, err := s.snarkSigningKey()
	require.NoError(t, err)
	want := key.VerificationKey()
	assert.Equal(t, want.Bytes(), vk.Bytes())
	_, err = os.Stat(snarkKeyPath(s.keys.stmKey))
	assert.NoError(t, err, "the SNARK key is persisted beside the STM key")
}

func TestLagrangeRegistrationCarriesVerifiedSnarkKey(t *testing.T) {
	t.Parallel()
	requireVerifiedSnarkRegistration(t, mithril.MithrilEraLagrange)
}

// The reference registers the SNARK key in every era, so that it is in place
// when the aggregator enters Lagrange.
func TestPythagorasRegistrationCarriesVerifiedSnarkKey(t *testing.T) {
	t.Parallel()
	requireVerifiedSnarkRegistration(t, mithril.MithrilEraPythagoras)
}

// Before Lagrange the SNARK key is best effort: a pool whose stake for the
// recording epoch the ledger cannot give yet still registers its STM key.
func TestPythagorasRegistrationFallsBackWithoutSnarkStake(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.stub.era = mithril.MithrilEraPythagoras
	s.start(t)

	got := testutil.RequireReceive(
		t, s.stub.registrations, testWait, "registration",
	)
	assert.Contains(t, got, "verification_key")
	assert.NotContains(t, got, "verification_key_for_snark")
	assert.NotContains(t, got, "proof_of_bound_possession_for_snark")
	_, err := os.Stat(snarkKeyPath(s.keys.stmKey))
	assert.ErrorIs(t, err, os.ErrNotExist)
}

func TestLagrangeRegistrationRequiresSnarkStake(t *testing.T) {
	t.Parallel()
	s := newTestSigner(t, testOptions{ownIsCurrent: true})
	s.lagrangeEra.Store(true)
	err := s.register(t.Context(), testEpoch)
	require.ErrorIs(t, err, errSnarkStake)
	assert.Empty(t, s.stub.registrations, "nothing is registered")
}

func TestLagrangeSignatureCommitsToSnarkAggregateKey(t *testing.T) {
	t.Parallel()
	s := newEraSigner(t, mithril.MithrilEraLagrange)
	s.start(t)

	got := testutil.RequireReceive(
		t, s.stub.signatures, testWait, "signature",
	)
	nextAVK, err := stmClosedRegistration(t, s.stub, s.stub.next).
		AggregateVerificationKey()
	require.NoError(t, err)
	nextSnark := snarkClosedRegistration(t, s.stub.next, testNextParams)
	wantMessage := mithril.ProtocolMessage{
		MessageParts: map[string]string{
			"next_aggregate_verification_key": nextAVK,
			"next_protocol_parameters":        testNextParams.ComputeHash(),
			"current_epoch":                   strconv.Itoa(testEpoch),
			mithril.MessagePartNextSnarkAVK:   nextSnark.AggregateVerificationKey(),
		},
		HashScheme: mithril.HashSchemeRigid,
	}.ComputeHash()
	assert.Equal(t, wantMessage, got["signed_message"])
}

func TestLagrangeSignatureCarriesSnarkSignature(t *testing.T) {
	t.Parallel()
	s := newEraSigner(t, mithril.MithrilEraLagrange)
	s.start(t)

	got := testutil.RequireReceive(
		t, s.stub.signatures, testWait, "signature",
	)
	raw, err := hex.DecodeString(got["signature"].(string))
	require.NoError(t, err)
	// Every lottery wins at phi_f 1.0: the STM part holds all 8 indexes
	// and is followed by the Jubjub signature, an empty index list and the
	// signer's position among the SNARK registrations.
	const stmLen = 8 + 8*8 + 48 + 8
	require.Len(t, raw, stmLen+96+8+8)
	currentSnark := snarkClosedRegistration(t, s.stub.current, testParams)
	key, err := s.snarkSigningKey()
	require.NoError(t, err)
	index, _, ok := currentSnark.SignerIndex(key.VerificationKey())
	require.True(t, ok)
	tail := raw[stmLen+96:]
	assert.Equal(t, uint64(0), binary.BigEndian.Uint64(tail[:8]))
	assert.Equal(t, index, binary.BigEndian.Uint64(tail[8:]))
}

func TestPythagorasSignatureIgnoresSnarkKeys(t *testing.T) {
	t.Parallel()
	s := newEraSigner(t, mithril.MithrilEraPythagoras)
	s.start(t)

	got := testutil.RequireReceive(
		t, s.stub.signatures, testWait, "signature",
	)
	nextAVK, err := stmClosedRegistration(t, s.stub, s.stub.next).
		AggregateVerificationKey()
	require.NoError(t, err)
	wantMessage := mithril.ProtocolMessage{MessageParts: map[string]string{
		"next_aggregate_verification_key": nextAVK,
		"next_protocol_parameters":        testNextParams.ComputeHash(),
		"current_epoch":                   strconv.Itoa(testEpoch),
	}}.ComputeHash()
	assert.Equal(t, wantMessage, got["signed_message"])
	raw, err := hex.DecodeString(got["signature"].(string))
	require.NoError(t, err)
	assert.Len(t, raw, 8+8*8+48+8, "no SNARK part in the Pythagoras encoding")
}

func TestLagrangeRefusesNextSignersWithoutSnarkKeys(t *testing.T) {
	t.Parallel()
	s := newEraSigner(t, mithril.MithrilEraLagrange)
	for i := range s.stub.next {
		s.stub.next[i].VerificationKeySnark = ""
		s.stub.next[i].VerificationKeySignatureSnark = ""
		s.stub.next[i].ProofOfBoundPossessionSnark = ""
	}
	s.lagrangeEra.Store(true)
	done, err := s.signStakeDistribution(t.Context(), &mithril.EpochSettings{
		Epoch:          testEpoch,
		CurrentSigners: s.stub.current,
		NextSigners:    s.stub.next,
	})
	require.Error(t, err)
	assert.False(t, done)
	assert.Contains(t, err.Error(), "SNARK aggregate verification key")
}

func TestLagrangeRefusesSnarkKeyWithoutValidProofOfPossession(t *testing.T) {
	t.Parallel()
	s := newEraSigner(t, mithril.MithrilEraLagrange)
	// Another signer's proof does not bind this key.
	s.stub.next[1].ProofOfBoundPossessionSnark =
		s.stub.next[2].ProofOfBoundPossessionSnark
	s.lagrangeEra.Store(true)
	done, err := s.signStakeDistribution(t.Context(), &mithril.EpochSettings{
		Epoch:          testEpoch,
		CurrentSigners: s.stub.current,
		NextSigners:    s.stub.next,
	})
	require.Error(t, err)
	assert.False(t, done)
	assert.Contains(t, err.Error(), "proof of bound possession")
}

func TestRoundRefusesUnknownEra(t *testing.T) {
	t.Parallel()
	s := newEraSigner(t, "hypatia")
	_, err := s.lagrange(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "hypatia")
}
