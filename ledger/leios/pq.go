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
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/gouroboros/kes"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/pornin/go-fn-dsa/fndsa"
)

// Post-quantum Leios votes are FN-DSA-512 signatures as CIP-0206 objects. A
// certificate is the list of the signers' vote signatures in voter order, in
// place of one aggregated BLS signature, and each is verified against the
// signer's registered key: FN-DSA has no aggregation, so the certificate
// grows with the number of signers.
//
// Committee seats are persistent: ComputeCommittee seats the top pools by
// stake from the snapshot and no vote is eligible by a per-election draw. A
// voter is therefore named by its seat index, and its public key is the one
// its pool registered, never carried in the vote or the certificate.

const (
	// pqVoteDomain prefixes every signed vote message, so a vote key's
	// signature is never valid in another protocol that signs the same
	// bytes.
	pqVoteDomain = "dingo-leios-vote-fndsa512-v1\x00"
	// pqKeyProofDomain prefixes the message a registered vote key signs to
	// prove possession of itself.
	pqKeyProofDomain = "dingo-leios-vote-key-fndsa512-v1\x00"

	pqVoteSeedSize = 32
	// pqVoteListEntryHeader is the voter id and signature object length of
	// one vote list entry, both big-endian uint16.
	pqVoteListEntryHeader = 4
)

// pqVoteKey is the secret of a post-quantum vote key: the seed, the signing
// key expanded from it once, and the public key object registered for it.
type pqVoteKey struct {
	seed []byte
	sk   []byte
	pub  []byte
}

// NewPQVoteSigningKey derives the FN-DSA-512 vote key of a 32-byte seed.
func NewPQVoteSigningKey(seed []byte) (*VoteSigningKey, error) {
	if len(seed) != pqVoteSeedSize {
		return nil, fmt.Errorf(
			"%w: FN-DSA vote key seed must be %d bytes, got %d",
			ErrInvalidSigningKey,
			pqVoteSeedSize,
			len(seed),
		)
	}
	// KeyGen takes its whole random input from the seed, as the CIP-0206
	// scheme's own PublicKeyObject does, so the key matches that object.
	sk, vk, err := fndsa.KeyGen(kes.FNDSA512LogN, bytes.NewReader(seed))
	if err != nil {
		return nil, fmt.Errorf("derive FN-DSA vote key: %w", err)
	}
	pub, err := pqcrypto.Encode(
		pqcrypto.AlgFNDSA512,
		pqcrypto.KindPublicKey,
		vk,
	)
	if err != nil {
		return nil, fmt.Errorf("encode FN-DSA vote public key: %w", err)
	}
	return &VoteSigningKey{
		pq: &pqVoteKey{seed: slices.Clone(seed), sk: sk, pub: pub},
	}, nil
}

// IsPQ reports whether the key signs with a post-quantum scheme.
func (k *VoteSigningKey) IsPQ() bool {
	return k != nil && k.pq != nil
}

func signPQVote(key *VoteSigningKey, msg []byte) ([]byte, error) {
	return signPQDomain(key, pqVoteDomain, msg)
}

func signPQDomain(
	key *VoteSigningKey,
	domain string,
	msg []byte,
) ([]byte, error) {
	if !key.IsPQ() {
		return nil, errors.New("not a post-quantum vote signing key")
	}
	sig, err := fndsa.Sign(
		nil,
		key.pq.sk,
		fndsa.DOMAIN_NONE,
		0,
		append([]byte(domain), msg...),
	)
	if err != nil {
		return nil, fmt.Errorf("sign with FN-DSA: %w", err)
	}
	return pqcrypto.Encode(pqcrypto.AlgFNDSA512, pqcrypto.KindSignature, sig)
}

// VerifyPQVoteSignature verifies a vote signature object against a
// registered public key object. A malformed object and a signature that does
// not verify both fail; only the latter wraps ErrInvalidSignature.
func VerifyPQVoteSignature(pub, msg, sig []byte) error {
	return verifyPQDomain(pub, pqVoteDomain, msg, sig)
}

func verifyPQDomain(pub []byte, domain string, msg, sig []byte) error {
	ok, err := pqcrypto.VerifyObject(pub, append([]byte(domain), msg...), sig)
	if err != nil {
		return fmt.Errorf("post-quantum vote signature: %w", err)
	}
	if !ok {
		return ErrInvalidSignature
	}
	return nil
}

// PQRegistration returns the Leios key a pool registers for a post-quantum
// vote key: the public key object and a signature over it that proves
// possession.
func (k *VoteSigningKey) PQRegistration() (*lcommon.LeiosKey, error) {
	if !k.IsPQ() {
		return nil, errors.New("not a post-quantum vote signing key")
	}
	proof, err := signPQDomain(k, pqKeyProofDomain, k.pq.pub)
	if err != nil {
		return nil, err
	}
	return &lcommon.LeiosKey{
		PublicKey:       slices.Clone(k.pq.pub),
		PossessionProof: proof,
	}, nil
}

// verifiedPQLeiosKey returns the public key object of a registered key whose
// proof of possession verifies.
func verifiedPQLeiosKey(key *lcommon.LeiosKey) ([]byte, error) {
	if key == nil {
		return nil, errors.New("nil leios key")
	}
	pub, err := pqcrypto.DecodeAs(key.PublicKey, pqcrypto.KindPublicKey)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPublicKey, err)
	}
	if pub.Alg != pqcrypto.AlgFNDSA512 {
		return nil, fmt.Errorf(
			"%w: unsupported vote key scheme %s",
			ErrInvalidPublicKey,
			pub.Alg,
		)
	}
	if err := verifyPQDomain(
		key.PublicKey,
		pqKeyProofDomain,
		key.PublicKey,
		key.PossessionProof,
	); err != nil {
		return nil, fmt.Errorf("leios key proof of possession: %w", err)
	}
	return key.PublicKey, nil
}

// BuildPQEbCertificate builds the certificate of verified post-quantum
// votes for one endorser block: the signers bitfield over the committee, as
// in a BLS certificate, and as its signature the vote list object. A list
// body is one entry per signer in ascending voter order:
//
//	voter id (uint16 BE) || signature object length (uint16 BE) || signature object
//
// Only verified votes may be listed.
func BuildPQEbCertificate(
	slotNo uint64,
	ebHash lcommon.Blake2b256,
	committee *Committee,
	verifiedVotes []VerifiedVote,
) (*lcommon.LeiosEbCertificate, error) {
	if committee == nil {
		return nil, errors.New("nil committee")
	}
	if len(verifiedVotes) == 0 {
		return nil, errors.New("no verified votes to list")
	}
	committeeSize := committee.Size()
	if committeeSize > 0xFFFF+1 {
		return nil, fmt.Errorf(
			"committee size %d exceeds the 16-bit voter id of a vote list",
			committeeSize,
		)
	}
	signers := make([]byte, lcommon.LeiosSignerBitfieldSize(committeeSize))
	votes := slices.Clone(verifiedVotes)
	slices.SortFunc(votes, func(a, b VerifiedVote) int {
		switch {
		case a.VoterId < b.VoterId:
			return -1
		case a.VoterId > b.VoterId:
			return 1
		}
		return 0
	})
	var body []byte
	for i, vote := range votes {
		if vote.VoterId >= committeeSize {
			return nil, fmt.Errorf(
				"voter id %d out of range for committee size %d",
				vote.VoterId,
				committeeSize,
			)
		}
		if i > 0 && votes[i-1].VoterId == vote.VoterId {
			return nil, fmt.Errorf(
				"duplicate vote for voter id %d",
				vote.VoterId,
			)
		}
		if !pqcrypto.IsSignatureObject(vote.Signature) ||
			len(vote.Signature) > 0xFFFF {
			return nil, fmt.Errorf(
				"vote of voter id %d is not a signature object",
				vote.VoterId,
			)
		}
		signers[vote.VoterId/8] |= 1 << (7 - vote.VoterId%8)
		// Both are bounded above: the id by the committee size, the
		// length by the 0xFFFF check.
		body = binary.BigEndian.AppendUint16(
			body,
			uint16(vote.VoterId), //nolint:gosec
		)
		body = binary.BigEndian.AppendUint16(
			body,
			uint16(len(vote.Signature)), //nolint:gosec
		)
		body = append(body, vote.Signature...)
	}
	list, err := pqcrypto.Encode(
		pqcrypto.AlgFNDSA512VoteList,
		pqcrypto.KindSignature,
		body,
	)
	if err != nil {
		return nil, fmt.Errorf("encode vote list: %w", err)
	}
	cert := &lcommon.LeiosEbCertificate{
		SlotNo:              slotNo,
		EndorserBlockHash:   ebHash,
		Signers:             signers,
		AggregatedSignature: list,
	}
	if err := cert.Validate(committeeSize); err != nil {
		return nil, fmt.Errorf("built certificate is invalid: %w", err)
	}
	return cert, nil
}

// pqCertVote is one decoded entry of a certificate's vote list.
type pqCertVote struct {
	voterId   uint64
	signature []byte
}

// decodePQVoteList decodes a certificate's vote list against its signers
// bitfield. The listed voters must be strictly ascending, which makes a
// duplicate unrepresentable, seats of the committee, and exactly the seats
// the bitfield sets.
func decodePQVoteList(
	signers []byte,
	list []byte,
	committeeSize uint64,
) ([]pqCertVote, error) {
	obj, err := pqcrypto.DecodeAs(list, pqcrypto.KindSignature)
	if err != nil {
		return nil, err
	}
	if obj.Alg != pqcrypto.AlgFNDSA512VoteList {
		return nil, fmt.Errorf("%s is not a vote list", obj.Alg)
	}
	var votes []pqCertVote
	body := obj.Body
	for len(body) > 0 {
		if len(body) < pqVoteListEntryHeader {
			return nil, errors.New("truncated vote list entry")
		}
		voterId := uint64(binary.BigEndian.Uint16(body))
		size := int(binary.BigEndian.Uint16(body[2:]))
		body = body[pqVoteListEntryHeader:]
		if size == 0 || size > len(body) {
			return nil, fmt.Errorf(
				"vote list entry for voter %d has a bad signature length %d",
				voterId,
				size,
			)
		}
		if voterId >= committeeSize {
			return nil, fmt.Errorf(
				"voter id %d out of range for committee size %d",
				voterId,
				committeeSize,
			)
		}
		if n := len(votes); n > 0 && votes[n-1].voterId >= voterId {
			return nil, fmt.Errorf(
				"vote list is not in ascending voter order at voter %d",
				voterId,
			)
		}
		votes = append(votes, pqCertVote{voterId, body[:size]})
		body = body[size:]
	}
	listed := 0
	for voterId := range committeeSize {
		if lcommon.LeiosSignerBit(signers, voterId) {
			listed++
		}
	}
	if listed != len(votes) {
		return nil, fmt.Errorf(
			"signers bitfield sets %d seats but %d votes are listed",
			listed,
			len(votes),
		)
	}
	for _, vote := range votes {
		if !lcommon.LeiosSignerBit(signers, vote.voterId) {
			return nil, fmt.Errorf(
				"voter %d is listed but not set in the signers bitfield",
				vote.voterId,
			)
		}
	}
	return votes, nil
}
