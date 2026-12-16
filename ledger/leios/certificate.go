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
	"errors"
	"fmt"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// ErrQuorumNotMet is returned when a certificate's signers do not
// represent enough stake to meet the quorum threshold.
var ErrQuorumNotMet = errors.New("stake quorum not met")

// ErrInvalidCertificate marks a VoteManager.ValidateDijkstraCertificate
// failure as a verdict on the certificate: a malformed aggregate signature or
// signer bitfield, a signer with no usable key, a quorum shortfall, or an
// aggregate signature that does not verify. Every other failure means the
// committee could not be resolved, so the certificate was never checked.
var ErrInvalidCertificate = errors.New("invalid Dijkstra Leios certificate")

// VerifiedVote identifies a committee member whose vote signature has been
// cryptographically verified, for aggregation into a certificate.
type VerifiedVote struct {
	VoterId   uint64
	Signature []byte // 48-byte compressed G1 BLS vote signature, or an FN-DSA signature object
}

// BuildEbCertificate aggregates verified votes for one endorser block into
// a CIP-0164 certificate: a signers bitfield over the committee plus one
// aggregated BLS signature. Only cryptographically verified votes may be
// aggregated -- including an unverified signature would silently produce a
// certificate that fails verification.
//
// The vote manager publishes the certificate with its quorum event.
func BuildEbCertificate(
	slotNo uint64,
	ebHash lcommon.Blake2b256,
	committee *Committee,
	verifiedVotes []VerifiedVote,
) (*lcommon.LeiosEbCertificate, error) {
	if committee == nil {
		return nil, errors.New("nil committee")
	}
	if len(verifiedVotes) == 0 {
		return nil, errors.New("no verified votes to aggregate")
	}
	committeeSize := committee.Size()
	signers := make(
		[]byte,
		lcommon.LeiosSignerBitfieldSize(committeeSize),
	)
	sigs := make([][]byte, 0, len(verifiedVotes))
	for _, vote := range verifiedVotes {
		if vote.VoterId >= committeeSize {
			return nil, fmt.Errorf(
				"voter id %d out of range for committee size %d",
				vote.VoterId,
				committeeSize,
			)
		}
		// Bits are MSB-first, matching lcommon.LeiosSignerBit
		byteIdx := vote.VoterId / 8
		bitMask := byte(1) << (7 - vote.VoterId%8)
		if signers[byteIdx]&bitMask != 0 {
			return nil, fmt.Errorf(
				"duplicate vote for voter id %d",
				vote.VoterId,
			)
		}
		signers[byteIdx] |= bitMask
		sigs = append(sigs, vote.Signature)
	}
	aggSig, err := AggregateSignatures(sigs)
	if err != nil {
		return nil, fmt.Errorf("aggregate vote signatures: %w", err)
	}
	cert := &lcommon.LeiosEbCertificate{
		SlotNo:              slotNo,
		EndorserBlockHash:   ebHash,
		Signers:             signers,
		AggregatedSignature: aggSig,
	}
	if err := cert.Validate(committeeSize); err != nil {
		return nil, fmt.Errorf("built certificate is invalid: %w", err)
	}
	return cert, nil
}
