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
//
// The CBOR envelopes are ported from mithril-stm 0.14.4 at Mithril release
// 2650.0: src/protocol/aggregate_signature/signature.rs
// (AggregateSignatureCborEnvelope), src/proof_system/concatenation/proof.rs
// (ConcatenationProofCborEnvelope), src/protocol/single_signature/
// (SingleSignature, SingleSignatureWithRegisteredPartyCborEnvelope),
// src/protocol/key_registration/closed_registration_entry.rs
// (ClosedRegistrationEntryCborEnvelope) and
// src/membership_commitment/merkle_tree/path.rs (MerkleBatchPath).
// Mithril: Copyright 2022 Input Output (Hong Kong) Ltd., Apache-2.0.
// Modifications: translated from Rust to Go.

package mithril

import (
	"errors"
	"fmt"

	"github.com/fxamacker/cbor/v2"
)

// errSTMUnsupportedProofSystem is returned for an aggregate signature whose
// proof system Dingo cannot verify.
var errSTMUnsupportedProofSystem = errors.New(
	"unsupported aggregate signature proof system",
)

// Aggregate signature types of mithril-stm's AggregateSignatureType.
const (
	stmSignatureTypeConcatenation = 0
	stmSignatureTypeSnark         = 1
	stmSignatureTypeIvcSnark      = 2
)

// stmCBORMode only bounds the work of the well-formedness pass over input that
// is already in memory. The counts that bound allocation are checked against
// the stm limits before the elements are decoded.
var stmCBORMode = mustCBORDecMode(cbor.DecOptions{
	DupMapKey:        cbor.DupMapKeyEnforcedAPF,
	MaxArrayElements: 1 << 20,
	MaxMapPairs:      64,
	MaxNestedLevels:  8,
})

type stmCBORAggregateEnvelope struct {
	SignatureType *uint8  `cbor:"signature_type"`
	ProofBytes    *[]byte `cbor:"proof_bytes"`
}

type stmCBORProofEnvelope struct {
	SignatureBytes  cbor.RawMessage `cbor:"signature_bytes"`
	BatchProofBytes *[]byte         `cbor:"batch_proof_bytes"`
}

type stmCBORSigWithPartyEnvelope struct {
	SignatureBytes         *[]byte `cbor:"signature_bytes"`
	RegistrationEntryBytes *[]byte `cbor:"registration_entry_bytes"`
}

type stmCBORSingleSignature struct {
	Sigma       *[]byte         `cbor:"sigma"`
	Indexes     cbor.RawMessage `cbor:"indexes"`
	SignerIndex *uint64         `cbor:"signer_index"`
}

type stmCBORRegistrationEntry struct {
	VerificationKeyBytes *[]byte `cbor:"verification_key_bytes"`
	Stake                *uint64 `cbor:"stake"`
}

type stmCBORBatchPath struct {
	Values  cbor.RawMessage `cbor:"values"`
	Indices cbor.RawMessage `cbor:"indices"`
}

// parseSTMAggregateSignatureCBOR decodes the CBOR envelope that follows the
// CBOR v1 version byte. Only the Concatenation proof system is verifiable; the
// SNARK types are refused without reading their proofs. Trailing bytes are
// refused, which the Rust decoder tolerates; the encoder never writes them.
func parseSTMAggregateSignatureCBOR(
	payload []byte,
) (*stmAggregateSignature, error) {
	var env stmCBORAggregateEnvelope
	if err := stmCBORMode.Unmarshal(payload, &env); err != nil {
		return nil, fmt.Errorf("aggregate signature envelope: %w", err)
	}
	if env.SignatureType == nil || env.ProofBytes == nil {
		return nil, errors.New("aggregate signature envelope: missing field")
	}
	switch *env.SignatureType {
	case stmSignatureTypeConcatenation:
		return parseSTMConcatenationProof(*env.ProofBytes)
	case stmSignatureTypeSnark, stmSignatureTypeIvcSnark:
		return nil, fmt.Errorf(
			"%w: SNARK aggregate signature (type %d) cannot be verified",
			errSTMUnsupportedProofSystem, *env.SignatureType,
		)
	default:
		return nil, fmt.Errorf(
			"aggregate signature envelope: unknown type %d",
			*env.SignatureType,
		)
	}
}

// parseSTMConcatenationProof follows ConcatenationProof::from_bytes: CBOR v1
// when the first byte is the version byte, otherwise the legacy layout.
func parseSTMConcatenationProof(
	proof []byte,
) (*stmAggregateSignature, error) {
	if len(proof) == 0 || proof[0] != codecVersionCBORV1 {
		return parseSTMConcatenationProofLegacy(proof, 0)
	}
	var env stmCBORProofEnvelope
	if err := stmCBORMode.Unmarshal(proof[1:], &env); err != nil {
		return nil, fmt.Errorf("concatenation proof envelope: %w", err)
	}
	if env.SignatureBytes == nil || env.BatchProofBytes == nil {
		return nil, errors.New("concatenation proof envelope: missing field")
	}
	count, rest, err := cborArrayHeader(env.SignatureBytes)
	if err != nil {
		return nil, fmt.Errorf("concatenation proof signatures: %w", err)
	}
	if count > stmMaxSigners {
		return nil, fmt.Errorf(
			"%w: %d signatures exceed limit %d",
			errCertificateChainBudget, count, stmMaxSigners,
		)
	}
	ret := &stmAggregateSignature{
		Signatures: make([]stmSingleSignatureWithRegisteredParty, 0, count),
	}
	indicesLeft := uint64(stmMaxLotteryIndices)
	for range count {
		var sigBytes []byte
		rest, err = stmCBORMode.UnmarshalFirst(rest, &sigBytes)
		if err != nil {
			return nil, fmt.Errorf("concatenation proof signature: %w", err)
		}
		sig, err := parseSTMSigWithPartyCBOR(sigBytes, indicesLeft)
		if err != nil {
			return nil, err
		}
		indicesLeft -= uint64(len(sig.Sig.Indexes))
		ret.Signatures = append(ret.Signatures, *sig)
	}
	batch, err := parseSTMBatchPathCBOR(*env.BatchProofBytes)
	if err != nil {
		return nil, err
	}
	ret.BatchProof = *batch
	return ret, nil
}

func parseSTMSigWithPartyCBOR(
	raw []byte,
	maxIndexes uint64,
) (*stmSingleSignatureWithRegisteredParty, error) {
	if len(raw) == 0 || raw[0] != codecVersionCBORV1 {
		return parseSTMSignatureWithRegisteredPartyBytes(raw, maxIndexes)
	}
	var env stmCBORSigWithPartyEnvelope
	if err := stmCBORMode.Unmarshal(raw[1:], &env); err != nil {
		return nil, fmt.Errorf("signature with registered party: %w", err)
	}
	if env.SignatureBytes == nil || env.RegistrationEntryBytes == nil {
		return nil, errors.New("signature with registered party: missing field")
	}
	sig, err := parseSTMSingleSignatureCBOR(*env.SignatureBytes, maxIndexes)
	if err != nil {
		return nil, err
	}
	party, err := parseSTMRegistrationEntryCBOR(*env.RegistrationEntryBytes)
	if err != nil {
		return nil, err
	}
	return &stmSingleSignatureWithRegisteredParty{Sig: *sig, RegParty: *party}, nil
}

func parseSTMSingleSignatureCBOR(
	raw []byte,
	maxIndexes uint64,
) (*stmSingleSignature, error) {
	if len(raw) == 0 || raw[0] != codecVersionCBORV1 {
		return parseSTMSingleSignatureBytes(raw, maxIndexes)
	}
	var v stmCBORSingleSignature
	if err := stmCBORMode.Unmarshal(raw[1:], &v); err != nil {
		return nil, fmt.Errorf("single signature: %w", err)
	}
	if v.Sigma == nil || v.Indexes == nil || v.SignerIndex == nil {
		return nil, errors.New("single signature: missing field")
	}
	if len(*v.Sigma) != 48 {
		return nil, fmt.Errorf(
			"single signature: sigma is %d bytes, want 48", len(*v.Sigma),
		)
	}
	count, _, err := cborArrayHeader(v.Indexes)
	if err != nil {
		return nil, fmt.Errorf("single signature indexes: %w", err)
	}
	if count > maxIndexes {
		return nil, fmt.Errorf(
			"%w: lottery indices exceed limit %d",
			errCertificateChainBudget, maxIndexes,
		)
	}
	var indexes []uint64
	if err := stmCBORMode.Unmarshal(v.Indexes, &indexes); err != nil {
		return nil, fmt.Errorf("single signature indexes: %w", err)
	}
	if indexes == nil {
		indexes = []uint64{}
	}
	return &stmSingleSignature{
		Sigma:       *v.Sigma,
		Indexes:     indexes,
		SignerIndex: *v.SignerIndex,
	}, nil
}

func parseSTMRegistrationEntryCBOR(
	raw []byte,
) (*stmClosedRegistrationEntry, error) {
	if len(raw) == 0 || raw[0] != codecVersionCBORV1 {
		return parseSTMClosedRegistrationEntryBytes(raw)
	}
	var v stmCBORRegistrationEntry
	if err := stmCBORMode.Unmarshal(raw[1:], &v); err != nil {
		return nil, fmt.Errorf("registration entry: %w", err)
	}
	if v.VerificationKeyBytes == nil || v.Stake == nil {
		return nil, errors.New("registration entry: missing field")
	}
	if len(*v.VerificationKeyBytes) != 96 {
		return nil, fmt.Errorf(
			"registration entry: verification key is %d bytes, want 96",
			len(*v.VerificationKeyBytes),
		)
	}
	return &stmClosedRegistrationEntry{
		VerificationKey: *v.VerificationKeyBytes,
		Stake:           *v.Stake,
	}, nil
}

func parseSTMBatchPathCBOR(raw []byte) (*stmMerkleBatchPath, error) {
	if len(raw) == 0 || raw[0] != codecVersionCBORV1 {
		return parseSTMMerkleBatchPathBytes(raw)
	}
	var v stmCBORBatchPath
	if err := stmCBORMode.Unmarshal(raw[1:], &v); err != nil {
		return nil, fmt.Errorf("merkle batch path: %w", err)
	}
	if v.Values == nil || v.Indices == nil {
		return nil, errors.New("merkle batch path: missing field")
	}
	nValues, rest, err := cborArrayHeader(v.Values)
	if err != nil {
		return nil, fmt.Errorf("merkle batch path values: %w", err)
	}
	nIndices, _, err := cborArrayHeader(v.Indices)
	if err != nil {
		return nil, fmt.Errorf("merkle batch path indices: %w", err)
	}
	if nValues > stmMaxBatchPathValues || nIndices > stmMaxSigners {
		return nil, fmt.Errorf(
			"%w: batch proof has %d values and %d indices",
			errCertificateChainBudget, nValues, nIndices,
		)
	}
	ret := &stmMerkleBatchPath{
		Values:  make([][]byte, 0, nValues),
		Indices: make([]int, 0, nIndices),
	}
	for range nValues {
		var value []byte
		rest, err = stmCBORMode.UnmarshalFirst(rest, &value)
		if err != nil {
			return nil, fmt.Errorf("merkle batch path value: %w", err)
		}
		if len(value) != 32 {
			return nil, fmt.Errorf(
				"merkle batch path value is %d bytes, want 32", len(value),
			)
		}
		ret.Values = append(ret.Values, value)
	}
	var indices []uint64
	if err := stmCBORMode.Unmarshal(v.Indices, &indices); err != nil {
		return nil, fmt.Errorf("merkle batch path indices: %w", err)
	}
	for _, index := range indices {
		if index > stmMaxMerkleLeaves {
			return nil, fmt.Errorf(
				"merkle batch path index %d out of range", index,
			)
		}
		ret.Indices = append(ret.Indices, int(index)) //nolint:gosec // bounded above
	}
	return ret, nil
}

// cborArrayHeader returns the element count of a definite-length CBOR array
// and the bytes after its header, so a count can be checked against a limit
// before any element is decoded. Mithril's encoder never writes indefinite
// lengths.
func cborArrayHeader(raw []byte) (uint64, []byte, error) {
	if len(raw) == 0 || raw[0]>>5 != 4 {
		return 0, nil, errors.New("not a CBOR array")
	}
	info := raw[0] & 0x1f
	rest := raw[1:]
	if info < 24 {
		return uint64(info), rest, nil
	}
	if info > 27 {
		return 0, nil, errors.New("indefinite-length CBOR array")
	}
	width := 1 << (info - 24)
	if len(rest) < width {
		return 0, nil, errors.New("truncated CBOR array header")
	}
	var n uint64
	for _, b := range rest[:width] {
		n = n<<8 | uint64(b)
	}
	return n, rest[width:], nil
}
