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

package leios

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testSigningKey returns a signing key built from a small non-zero scalar.
func testSigningKey(t *testing.T, scalar byte) *VoteSigningKey {
	t.Helper()
	require.NotZero(t, scalar)
	key, err := ParseVoteSigningKey(
		fmt.Sprintf("%064x", scalar),
	)
	require.NoError(t, err)
	return key
}

func TestVoteMessageBytes(t *testing.T) {
	t.Parallel()

	ebHash := lcommon.NewBlake2b256([]byte("endorser block"))
	msg := VoteMessageBytes(0x0102030405060708, ebHash)
	require.Len(t, msg, 40)
	assert.Equal(
		t,
		uint64(0x0102030405060708),
		binary.BigEndian.Uint64(msg[:8]),
	)
	assert.Equal(t, ebHash.Bytes(), msg[8:])
}

func TestPrototypeVoteMessageBytesIsBareHash(t *testing.T) {
	t.Parallel()
	rbHash := lcommon.NewBlake2b256([]byte("announcing-rb"))
	msg := PrototypeVoteMessageBytes(rbHash)
	require.Len(t, msg, 32)
	assert.Equal(t, rbHash.Bytes(), msg)
	encoded, err := cbor.Encode(rbHash.Bytes())
	require.NoError(t, err)
	assert.NotEqual(t, encoded, msg)
}

func TestPrototypeVoteMusashiVector(t *testing.T) {
	t.Parallel()

	// Fixed MinSig/PoP vector cross-checked with supranational/blst, the
	// independent BLS12-381 implementation the reference signs with.
	// Keeping the expected bytes literal makes this test fail if either the
	// Musashi message shape or cardano-crypto-leios ciphersuite DST changes
	// accidentally.
	rbHashBytes, err := hex.DecodeString(
		"000102030405060708090a0b0c0d0e0f" +
			"101112131415161718191a1b1c1d1e1f",
	)
	require.NoError(t, err)
	var rbHash lcommon.Blake2b256
	copy(rbHash[:], rbHashBytes)
	msg := PrototypeVoteMessageBytes(rbHash)
	assert.Equal(t, rbHashBytes, msg)

	key := testSigningKey(t, 42)
	sig, err := SignVote(key, msg)
	require.NoError(t, err)
	expectedSig, err := hex.DecodeString(
		"a331e72f9f7e207d9d3468d16847547e24f295cba9915a335" +
			"302d727ef0f006be5265f504534a946d095f4622cf6f60a",
	)
	require.NoError(t, err)
	assert.Equal(t, expectedSig, sig)

	publicKey, err := ParseVoterPublicKey(
		"ac7fa63dfc38bbf3712e27a180391bca4ccabf609c5967a0" +
			"592eff420b6235f3f2b323051cb099acc3969aca310f7ff4" +
			"191b2d6db43fafc2c9592f7e5f73981107975d3d92b8438" +
			"91e724dbc9f05b5eee5a3b2b1fc782ede8149f30830b84444",
	)
	require.NoError(t, err)
	require.NoError(t, VerifyVoteSignature(publicKey, msg, expectedSig))
}

func TestVerifyVoteSignatureWrongMessage(t *testing.T) {
	t.Parallel()

	key := testSigningKey(t, 42)
	msg := VoteMessageBytes(1234, lcommon.NewBlake2b256([]byte("eb")))
	sig, err := SignVote(key, msg)
	require.NoError(t, err)
	otherMsg := VoteMessageBytes(
		1235,
		lcommon.NewBlake2b256([]byte("eb")),
	)
	assert.ErrorIs(
		t,
		VerifyVoteSignature(key.PublicKey(), otherMsg, sig),
		ErrInvalidSignature,
	)
}

func TestVerifyVoteSignatureWrongKey(t *testing.T) {
	t.Parallel()

	key := testSigningKey(t, 42)
	otherKey := testSigningKey(t, 43)
	msg := VoteMessageBytes(1234, lcommon.NewBlake2b256([]byte("eb")))
	sig, err := SignVote(key, msg)
	require.NoError(t, err)
	assert.ErrorIs(
		t,
		VerifyVoteSignature(otherKey.PublicKey(), msg, sig),
		ErrInvalidSignature,
	)
}

func TestVerifyVoteSignatureMalformed(t *testing.T) {
	t.Parallel()

	key := testSigningKey(t, 42)
	msg := VoteMessageBytes(1234, lcommon.NewBlake2b256([]byte("eb")))
	// Wrong size
	assert.Error(t, VerifyVoteSignature(key.PublicKey(), msg, []byte{1}))
	// Garbage bytes of the right size
	garbage := make([]byte, lcommon.LeiosBlsSignatureSize)
	for i := range garbage {
		garbage[i] = 0xff
	}
	assert.Error(t, VerifyVoteSignature(key.PublicKey(), msg, garbage))
	// Point at infinity (compressed: 0xc0 then zeros) must be rejected
	infinity := make([]byte, lcommon.LeiosBlsSignatureSize)
	infinity[0] = 0xc0
	assert.Error(t, VerifyVoteSignature(key.PublicKey(), msg, infinity))
}

func TestVerifyAggregateSignatureCorrupted(t *testing.T) {
	t.Parallel()

	msg := VoteMessageBytes(99, lcommon.NewBlake2b256([]byte("eb")))
	key1 := testSigningKey(t, 11)
	key2 := testSigningKey(t, 22)
	sig1, err := SignVote(key1, msg)
	require.NoError(t, err)
	sig2, err := SignVote(key2, msg)
	require.NoError(t, err)
	aggSig, err := AggregateSignatures([][]byte{sig1, sig2})
	require.NoError(t, err)
	pubs := []*bls12381.G2Affine{key1.PublicKey(), key2.PublicKey()}

	// Aggregate of a different signer set must not verify
	assert.ErrorIs(
		t,
		VerifyAggregateSignature(pubs, msg, sig1),
		ErrInvalidSignature,
	)
	// Subset of public keys must not verify the full aggregate
	assert.ErrorIs(
		t,
		VerifyAggregateSignature(
			[]*bls12381.G2Affine{key1.PublicKey()}, msg, aggSig,
		),
		ErrInvalidSignature,
	)
}

func TestAggregateSignaturesInvalidInput(t *testing.T) {
	t.Parallel()

	_, err := AggregateSignatures(nil)
	assert.Error(t, err)
	_, err = AggregateSignatures([][]byte{{1, 2, 3}})
	assert.Error(t, err)
}

func TestVerifyAggregateSignatureNoKeys(t *testing.T) {
	t.Parallel()

	msg := VoteMessageBytes(99, lcommon.NewBlake2b256([]byte("eb")))
	key := testSigningKey(t, 11)
	sig, err := SignVote(key, msg)
	require.NoError(t, err)
	assert.Error(t, VerifyAggregateSignature(nil, msg, sig))
}

// testLeiosKey builds a LeiosKey with a proof over its public key under the
// dedicated proof-of-possession domain.
func testLeiosKey(t *testing.T, scalar byte) *lcommon.LeiosKey {
	t.Helper()
	return registeredVoteKey(t, testSigningKey(t, scalar))
}

func registeredVoteKey(t *testing.T, key *VoteSigningKey) *lcommon.LeiosKey {
	t.Helper()
	pub := key.PublicKeyBytes()
	proof, err := SignLeiosKeyProofOfPossession(key)
	require.NoError(t, err)
	return &lcommon.LeiosKey{PublicKey: pub, PossessionProof: proof}
}

func testUncompressedLeiosKey(
	t *testing.T,
	scalar byte,
) *lcommon.LeiosKey {
	t.Helper()
	key := testSigningKey(t, scalar)
	compressed := key.PublicKeyBytes()
	compressedProof, err := signWithDST(key, compressed, LeiosPoPDST)
	require.NoError(t, err)
	var proof bls12381.G1Affine
	n, err := proof.SetBytes(compressedProof)
	require.NoError(t, err)
	require.Equal(t, len(compressedProof), n)
	publicKey := key.PublicKey().RawBytes()
	possessionProof := proof.RawBytes()
	return &lcommon.LeiosKey{
		PublicKey:       publicKey[:],
		PossessionProof: possessionProof[:],
	}
}

func TestVerifyLeiosKeyProofOfPossession(t *testing.T) {
	t.Parallel()

	require.NoError(t, VerifyLeiosKeyProofOfPossession(testLeiosKey(t, 7)))
	if err := VerifyLeiosKeyProofOfPossession(
		testUncompressedLeiosKey(t, 8),
	); err != nil {
		t.Fatalf("uncompressed Leios key was rejected: %v", err)
	}
}

func TestVerifyLeiosKeyProofOfPossessionRejectsTrailingBytes(t *testing.T) {
	t.Parallel()

	compressed := testLeiosKey(t, 7)
	uncompressed := testUncompressedLeiosKey(t, 7)
	t.Run("public key", func(t *testing.T) {
		padded := &lcommon.LeiosKey{
			PublicKey: make(
				[]byte,
				lcommon.LeiosBlsUncompressedPublicKeySize,
			),
			PossessionProof: uncompressed.PossessionProof,
		}
		copy(padded.PublicKey, compressed.PublicKey)
		err := VerifyLeiosKeyProofOfPossession(padded)
		if err == nil {
			t.Fatal("padded compressed public key was accepted")
		}
		if !strings.Contains(err.Error(), "public key has 96 trailing bytes") {
			t.Fatalf("unexpected public-key rejection: %v", err)
		}
	})
	t.Run("proof", func(t *testing.T) {
		padded := &lcommon.LeiosKey{
			PublicKey: uncompressed.PublicKey,
			PossessionProof: make(
				[]byte,
				lcommon.LeiosBlsUncompressedPossessionProofSize,
			),
		}
		copy(padded.PossessionProof, compressed.PossessionProof)
		err := VerifyLeiosKeyProofOfPossession(padded)
		if err == nil {
			t.Fatal("padded compressed possession proof was accepted")
		}
		if !strings.Contains(
			err.Error(),
			"proof of possession has 48 trailing bytes",
		) {
			t.Fatalf("unexpected proof rejection: %v", err)
		}
	})
}

func TestVerifyLeiosKeyProofOfPossessionNil(t *testing.T) {
	t.Parallel()

	assert.Error(t, VerifyLeiosKeyProofOfPossession(nil))
}

func TestVerifyLeiosKeyProofOfPossessionWrongPublicKeyLength(t *testing.T) {
	t.Parallel()

	key := testLeiosKey(t, 7)
	key.PublicKey = key.PublicKey[:len(key.PublicKey)-1]
	assert.Error(t, VerifyLeiosKeyProofOfPossession(key))
}

// TestVerifyLeiosKeyProofOfPossessionMismatchedKeyAndProof covers a
// possession proof genuinely produced by a different key: upstream's
// "invalid proofs are treated as absent" rule depends on this failing.
func TestVerifyLeiosKeyProofOfPossessionMismatchedKeyAndProof(t *testing.T) {
	t.Parallel()

	honest := testLeiosKey(t, 7)
	other := testLeiosKey(t, 9)
	tampered := &lcommon.LeiosKey{
		PublicKey:       honest.PublicKey,
		PossessionProof: other.PossessionProof,
	}
	assert.ErrorIs(
		t,
		VerifyLeiosKeyProofOfPossession(tampered),
		ErrInvalidSignature,
	)
}

// TestVerifyLeiosKeyProofOfPossessionRejectsVoteDomainProof pins the
// dedicated BLS_POP domain and rejects proofs made with the vote BLS_SIG
// domain, even when the message is the serialized public key.
func TestVerifyLeiosKeyProofOfPossessionRejectsVoteSignatureAsProof(
	t *testing.T,
) {
	t.Parallel()

	key := testSigningKey(t, 7)
	pub := key.PublicKeyBytes()
	voteSig, err := SignVote(key, pub)
	require.NoError(t, err)
	assert.Error(t, VerifyLeiosKeyProofOfPossession(&lcommon.LeiosKey{
		PublicKey:       pub,
		PossessionProof: voteSig,
	}))
}

func TestTrustedLeiosKeyAcceptsAKeyWithoutProof(t *testing.T) {
	t.Parallel()

	for name, key := range map[string]*lcommon.LeiosKey{
		"compressed": {PublicKey: testLeiosKey(t, 7).PublicKey},
		"uncompressed": {
			PublicKey: testUncompressedLeiosKey(t, 8).PublicKey,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pub, err := trustedLeiosKey(key)
			require.NoError(t, err)
			require.NotNil(t, pub)
			require.False(t, pub.IsInfinity())
		})
	}
}

func TestTrustedLeiosKeyRejectsWhatItMustNotTrust(t *testing.T) {
	t.Parallel()

	_, err := trustedLeiosKey(nil)
	require.Error(t, err)

	// A key that carries a proof is not state-origin: it has to take the
	// verifying path.
	_, err = trustedLeiosKey(testLeiosKey(t, 7))
	require.Error(t, err)

	_, err = trustedLeiosKey(&lcommon.LeiosKey{
		PublicKey: bytes.Repeat([]byte{0x01}, 96),
	})
	require.ErrorIs(t, err, ErrInvalidPublicKey)

	// The compressed point at infinity.
	infinity := make([]byte, 96)
	infinity[0] = 0xc0
	_, err = trustedLeiosKey(&lcommon.LeiosKey{PublicKey: infinity})
	require.ErrorIs(t, err, ErrInvalidPublicKey)

	// The strict path still refuses a key with no proof.
	_, err = verifiedLeiosKey(
		&lcommon.LeiosKey{PublicKey: testLeiosKey(t, 7).PublicKey},
		lcommon.DijkstraBlsProofDomainPop,
	)
	require.Error(t, err)
}
