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
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/gouroboros/kes"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// VerifySignerRegistration checks that the pool signer's party ID names
// registered its STM verification key: the operational certificate is signed
// by a cold key that hashes to the pool ID, and the certificate's KES key
// signed the verification key and its proof of possession at the published
// KES period, and the proof of possession is valid for the key. It returns
// the pool's key hash.
//
// An aggregator publishes the signers whose keys make up the next epoch's
// aggregate verification key. A signer that trusted the list unverified could
// be led to sign a key set nobody's pool registered.
func VerifySignerRegistration(
	signer AggregatorSigner,
) (lcommon.PoolKeyHash, error) {
	var none lcommon.PoolKeyHash
	pool, opCert, err := verifySignerCertificate(signer)
	if err != nil {
		return none, err
	}
	signature, err := decodeKESSignature(signer.VerificationKeySignature)
	if err != nil {
		return none, err
	}
	raw, ok := decodePrimaryEncodedBytes(signer.VerificationKey)
	if !ok {
		return none, errors.New("could not decode verification key")
	}
	var vk stmSignerVerificationKey
	if err := json.Unmarshal(raw, &vk); err != nil {
		return none, fmt.Errorf("verification key: %w", err)
	}
	if len(vk.VK) != stmVerificationKeyBytes ||
		len(vk.Pop) != stmVerificationKeyBytes {
		return none, errors.New("verification key or its proof has the wrong length")
	}
	// A key whose holder cannot prove possession would let a rogue key
	// cancel honest keys out of the next aggregate verification key.
	if err := verifySTMProofOfPossession(vk.VK, vk.Pop); err != nil {
		return none, fmt.Errorf("verification key proof of possession: %w", err)
	}
	message := append(append([]byte(nil), vk.VK...), vk.Pop...)
	if !kes.VerifySignedKES(
		opCert.KesVkey, signer.KESPeriod, message, signature,
	) {
		return none, errors.New(
			"KES signature over the verification key does not verify",
		)
	}
	return pool, nil
}

// verifySignerCertificate checks the pool ID and operational certificate a
// registration names: the certificate is signed by a cold key that hashes to
// the pool ID.
func verifySignerCertificate(
	signer AggregatorSigner,
) (lcommon.PoolKeyHash, *ledger.OpCert, error) {
	var none lcommon.PoolKeyHash
	poolID, err := lcommon.NewPoolIdFromBech32(signer.PartyID)
	if err != nil {
		return none, nil, fmt.Errorf("party ID is not a pool ID: %w", err)
	}
	opCert, coldVKey, err := decodeOperationalCertificate(
		signer.OperationalCertificate,
	)
	if err != nil {
		return none, nil, err
	}
	pool := lcommon.PoolKeyHash(poolID)
	if hash := lcommon.Blake2b224Hash(coldVKey); !bytes.Equal(
		hash.Bytes(), pool.Bytes(),
	) {
		return none, nil, errors.New(
			"operational certificate cold key does not hash to the pool ID",
		)
	}
	if err := ledger.VerifyOpCertSignature(opCert, coldVKey); err != nil {
		return none, nil, fmt.Errorf("operational certificate: %w", err)
	}
	return pool, opCert, nil
}

// VerifySignerSnarkRegistration checks the SNARK key a signer registered. It
// returns nil for a signer that registered none. A key must carry a KES
// signature at the signer's published KES period and a proof of bound
// possession for the pool's stake and the epoch the registration was
// recorded at; either failing is an error, as the reference refuses the
// whole registration then.
func VerifySignerSnarkRegistration(
	signer AggregatorSigner,
	stake uint64,
	registrationEpoch uint64,
) (*SnarkVerificationKey, error) {
	if signer.VerificationKeySnark == "" {
		return nil, nil
	}
	pool, opCert, err := verifySignerCertificate(signer)
	if err != nil {
		return nil, err
	}
	vk, err := ParseSnarkVerificationKey(signer.VerificationKeySnark)
	if err != nil {
		return nil, err
	}
	signature, err := decodeKESSignature(signer.VerificationKeySignatureSnark)
	if err != nil {
		return nil, fmt.Errorf("SNARK verification key signature: %w", err)
	}
	if !kes.VerifySignedKES(
		opCert.KesVkey, signer.KESPeriod, vk.Bytes(), signature,
	) {
		return nil, errors.New(
			"KES signature over the SNARK verification key does not verify",
		)
	}
	proof, ok := decodePrimaryEncodedBytes(signer.ProofOfBoundPossessionSnark)
	if !ok {
		return nil, errors.New("could not decode SNARK proof of bound possession")
	}
	var poolBytes [28]byte
	copy(poolBytes[:], pool.Bytes())
	prefix := ProofOfBoundPossessionPrefix(stake, registrationEpoch, poolBytes)
	if err := vk.VerifyProofOfBoundPossession(prefix, proof); err != nil {
		return nil, err
	}
	return vk, nil
}

// decodeOperationalCertificate reads the wire form EncodeOperationalCertificate
// writes.
func decodeOperationalCertificate(
	encoded string,
) (*ledger.OpCert, []byte, error) {
	raw, ok := decodePrimaryEncodedBytes(encoded)
	if !ok {
		return nil, nil, errors.New("could not decode operational certificate")
	}
	var outer []json.RawMessage
	if err := json.Unmarshal(raw, &outer); err != nil || len(outer) != 2 {
		return nil, nil, errors.New("operational certificate is not a pair")
	}
	var fields []json.RawMessage
	if err := json.Unmarshal(outer[0], &fields); err != nil || len(fields) != 4 {
		return nil, nil, errors.New(
			"operational certificate body does not have four fields",
		)
	}
	opCert := &ledger.OpCert{}
	var coldVKey []byte
	for _, field := range []struct {
		raw json.RawMessage
		dst any
	}{
		{fields[0], &opCert.KesVkey},
		{fields[1], &opCert.IssueNumber},
		{fields[2], &opCert.KesPeriod},
		{fields[3], &opCert.ColdSignature},
		{outer[1], &coldVKey},
	} {
		if err := json.Unmarshal(field.raw, field.dst); err != nil {
			return nil, nil, fmt.Errorf("operational certificate: %w", err)
		}
	}
	return opCert, coldVKey, nil
}

// decodeKESSignature reads the wire form EncodeKESSignature writes back into
// the raw layout kes.Sign produces.
func decodeKESSignature(encoded string) ([]byte, error) {
	raw, ok := decodePrimaryEncodedBytes(encoded)
	if !ok {
		return nil, errors.New("could not decode KES signature")
	}
	type level struct {
		Sigma json.RawMessage `json:"sigma"`
		LhsPK []byte          `json:"lhs_pk"`
		RhsPK []byte          `json:"rhs_pk"`
	}
	var keys []byte
	for range kesSignatureDepth {
		var l level
		if err := json.Unmarshal(raw, &l); err != nil {
			return nil, fmt.Errorf("KES signature: %w", err)
		}
		// The outermost level joins the largest subtrees, and the raw layout
		// lists the innermost pair first.
		keys = append(append(append([]byte(nil), l.LhsPK...), l.RhsPK...), keys...)
		raw = l.Sigma
	}
	var leaf []byte
	if err := json.Unmarshal(raw, &leaf); err != nil {
		return nil, fmt.Errorf("KES signature leaf: %w", err)
	}
	out := slices.Concat(leaf, keys)
	if len(out) != kes.SignatureSize(kesSignatureDepth) {
		return nil, fmt.Errorf(
			"invalid KES signature length %d, want %d",
			len(out), kes.SignatureSize(kesSignatureDepth),
		)
	}
	return out, nil
}
