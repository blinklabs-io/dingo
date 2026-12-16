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
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
)

// certificateScaleVoters are the certificate signer counts measured: the
// devnet's three pools, then committee scales up to every mainnet pool.
var certificateScaleVoters = []int{3, 100, 450, 3000}

// certificateScaleKeys is how many distinct keys sign: voters reuse them
// cyclically, because the cost of verifying a signature or adding a public
// key does not depend on whether the key repeats, while generating and
// signing with 3000 FN-DSA keys would dominate the setup.
const certificateScaleKeys = 16

// scaleCommittee is an n-seat committee of equal stake.
func scaleCommittee(b *testing.B, n int) *Committee {
	b.Helper()
	stakes := make(map[string]uint64, n)
	for i := range n {
		hash := make([]byte, 28)
		binary.BigEndian.PutUint32(hash, uint32(i+1)) //nolint:gosec
		stakes[hex.EncodeToString(hash)] = 1000
	}
	committee, err := ComputeCommittee(5, 3, stakes, uint64(n)*1000, uint64(n)) //nolint:gosec
	if err != nil {
		b.Fatal(err)
	}
	return committee
}

// BenchmarkCertificateScale builds and verifies endorser block certificates
// whose every committee seat voted, for FN-DSA-512 vote lists and BLS
// aggregates, and reports each certificate's encoded size. Verification is
// the production path: per-vote parallel checks for a vote list, one summed
// public key and pairing for an aggregate.
func BenchmarkCertificateScale(b *testing.B) {
	msg := VoteMessageBytes(100, lcommon.Blake2b256{1})
	pqKeys := make([]*VoteSigningKey, certificateScaleKeys)
	pqSigs := make([][]byte, certificateScaleKeys)
	blsKeys := make([]*VoteSigningKey, certificateScaleKeys)
	blsSigs := make([][]byte, certificateScaleKeys)
	for i := range certificateScaleKeys {
		var err error
		if pqKeys[i], err = NewPQVoteSigningKey(bytes.Repeat([]byte{byte(i + 1)}, 32)); err != nil {
			b.Fatal(err)
		}
		if pqSigs[i], err = signPQVote(pqKeys[i], msg); err != nil {
			b.Fatal(err)
		}
		scalar := make([]byte, 32)
		scalar[31] = byte(i + 1)
		if blsKeys[i], err = ParseVoteSigningKey(hex.EncodeToString(scalar)); err != nil {
			b.Fatal(err)
		}
		if blsSigs[i], err = SignVote(blsKeys[i], msg); err != nil {
			b.Fatal(err)
		}
	}
	for _, n := range certificateScaleVoters {
		committee := scaleCommittee(b, n)
		pqVotes := make([]VerifiedVote, n)
		blsVotes := make([]VerifiedVote, n)
		pqVoterKeys := make([]voterKey, n)
		blsPubs := make([]*bls12381.G2Affine, n)
		for i := range n {
			k := i % certificateScaleKeys
			pqVotes[i] = VerifiedVote{VoterId: uint64(i), Signature: pqSigs[k]}   //nolint:gosec
			blsVotes[i] = VerifiedVote{VoterId: uint64(i), Signature: blsSigs[k]} //nolint:gosec
			pqVoterKeys[i] = voterKey{pq: pqKeys[k].PublicKeyBytes()}
			blsPubs[i] = blsKeys[k].PublicKey()
		}

		pqCert, err := BuildPQEbCertificate(100, lcommon.Blake2b256{1}, committee, pqVotes)
		if err != nil {
			b.Fatal(err)
		}
		blsCert, err := BuildEbCertificate(100, lcommon.Blake2b256{1}, committee, blsVotes)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("FN-DSA-512/voters=%d/Build", n), func(b *testing.B) {
			for b.Loop() {
				if _, err := BuildPQEbCertificate(100, lcommon.Blake2b256{1}, committee, pqVotes); err != nil {
					b.Fatal(err)
				}
			}
			reportCertificateBytes(b, pqCert)
		})
		b.Run(fmt.Sprintf("FN-DSA-512/voters=%d/Verify", n), func(b *testing.B) {
			for b.Loop() {
				votes, err := decodePQVoteList(pqCert.Signers, pqCert.AggregatedSignature, committee.Size())
				if err != nil {
					b.Fatal(err)
				}
				if err := verifyPQVotes(votes, pqVoterKeys, msg); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("BLS/voters=%d/Build", n), func(b *testing.B) {
			for b.Loop() {
				if _, err := BuildEbCertificate(100, lcommon.Blake2b256{1}, committee, blsVotes); err != nil {
					b.Fatal(err)
				}
			}
			reportCertificateBytes(b, blsCert)
		})
		b.Run(fmt.Sprintf("BLS/voters=%d/Verify", n), func(b *testing.B) {
			for b.Loop() {
				if err := VerifyAggregateSignature(blsPubs, msg, blsCert.AggregatedSignature); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func reportCertificateBytes(b *testing.B, cert *lcommon.LeiosEbCertificate) {
	b.Helper()
	encoded, err := cbor.Encode(cert)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(len(encoded)), "cert-bytes")
}
