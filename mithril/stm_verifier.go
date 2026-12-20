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
	"encoding"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"slices"

	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"golang.org/x/crypto/blake2b"
)

// stmBLSDomainSeparationTag is intentionally empty to match the Mithril
// reference implementation's BLS hash-to-curve domain separation tag.
var stmBLSDomainSeparationTag = []byte{}

// stmMaxMerkleLeaves bounds a Merkle commitment's leaf count so the padded
// tree's node count fits a 32-bit signed integer on every platform.
const stmMaxMerkleLeaves = 1 << 30

// errSTMUnsupportedTreeSize is returned for a Merkle commitment whose leaf
// count is zero or beyond stmMaxMerkleLeaves.
var errSTMUnsupportedTreeSize = errors.New("unsupported Merkle tree size")

type stmAggregateVerificationKey struct {
	MTCommitment stmMerkleTreeBatchCommitment `json:"mt_commitment"`
	TotalStake   uint64                       `json:"total_stake"`
}

type stmMerkleTreeBatchCommitment struct {
	Root     []byte `json:"root"`
	NrLeaves int    `json:"nr_leaves"`
}

// MarshalJSON writes the commitment as serde_json does: the root as an
// array of integers, and the PhantomData hasher as null.
func (c stmMerkleTreeBatchCommitment) MarshalJSON() ([]byte, error) {
	root := make([]int, len(c.Root))
	for i, v := range c.Root {
		root[i] = int(v)
	}
	return json.Marshal(struct {
		Root     []int `json:"root"`
		NrLeaves int   `json:"nr_leaves"`
		Hasher   any   `json:"hasher"`
	}{root, c.NrLeaves, nil})
}

type stmAggregateSignature struct {
	Signatures []stmSingleSignatureWithRegisteredParty `json:"signatures"`
	BatchProof stmMerkleBatchPath                      `json:"batch_proof"`
}

type stmSingleSignatureWithRegisteredParty struct {
	Sig      STMSingleSignature
	RegParty stmClosedRegistrationEntry
}

// STMSingleSignature is one signer's individual signature together with the
// lottery indexes it won and its position in the closed registration.
type STMSingleSignature struct {
	Sigma       []byte   `json:"sigma"`
	Indexes     []uint64 `json:"indexes"`
	SignerIndex uint64   `json:"signer_index"`
	// Snark is the SNARK signature a signer attaches in the Lagrange era;
	// nil leaves the encoding that Pythagoras aggregators expect.
	Snark *SnarkSingleSignature `json:"-"`
}

type stmClosedRegistrationEntry struct {
	VerificationKey []byte
	Stake           uint64
}

type stmMerkleBatchPath struct {
	Values  [][]byte `json:"values"`
	Indices []int    `json:"indices"`
}

type stmSignerVerificationKey struct {
	VK  []byte `json:"vk"`
	Pop []byte `json:"pop"`
}

func (e *stmClosedRegistrationEntry) UnmarshalJSON(data []byte) error {
	var tuple []json.RawMessage
	if err := json.Unmarshal(data, &tuple); err != nil {
		return fmt.Errorf(
			"unmarshal tuple for closed registration entry: %w",
			err,
		)
	}
	if len(tuple) != 2 {
		return fmt.Errorf(
			"expected 2-tuple registration entry, got %d fields",
			len(tuple),
		)
	}
	if err := json.Unmarshal(tuple[0], &e.VerificationKey); err != nil {
		return fmt.Errorf("decoding registration verification key: %w", err)
	}
	if err := json.Unmarshal(tuple[1], &e.Stake); err != nil {
		return fmt.Errorf("decoding registration stake: %w", err)
	}
	return nil
}

func (s *stmSingleSignatureWithRegisteredParty) UnmarshalJSON(
	data []byte,
) error {
	var tuple []json.RawMessage
	if err := json.Unmarshal(data, &tuple); err != nil {
		return fmt.Errorf(
			"unmarshal tuple for signature with registered party: %w",
			err,
		)
	}
	if len(tuple) != 2 {
		return fmt.Errorf(
			"expected 2-tuple signature/register entry, got %d fields",
			len(tuple),
		)
	}
	if err := json.Unmarshal(tuple[0], &s.Sig); err != nil {
		return fmt.Errorf("decoding single signature: %w", err)
	}
	if err := json.Unmarshal(tuple[1], &s.RegParty); err != nil {
		return fmt.Errorf("decoding registered party: %w", err)
	}
	return nil
}

func verifySTMCertificate(
	cert *Certificate,
	budget *certificateChainBudget,
) error {
	if cert == nil {
		return errors.New("certificate is nil")
	}
	if cert.IsGenesis() {
		return nil
	}
	return verifySTMSignature(
		[]byte(cert.SignedMessage),
		cert.AggregateVerificationKey,
		cert.MultiSignature,
		cert.Metadata.Parameters,
		budget,
	)
}

func verifySTMSignature(
	msg []byte,
	encodedAVK string,
	encodedSig string,
	params ProtocolParameters,
	budget *certificateChainBudget,
) error {
	avk, err := parseSTMAggregateVerificationKey(encodedAVK)
	if err != nil {
		return fmt.Errorf("parsing aggregate verification key: %w", err)
	}
	aggrSig, err := parseSTMAggregateSignature(encodedSig)
	if err != nil {
		return fmt.Errorf("parsing multi-signature: %w", err)
	}
	// Counts and cost are settled before any signature, lottery or Merkle
	// verification runs.
	if err := checkSTMAggregateSignatureCounts(aggrSig); err != nil {
		return err
	}
	if err := budget.chargeWork(stmAggregateSignatureWork(aggrSig)); err != nil {
		return err
	}
	return verifySTMConcatenationProof(msg, avk, aggrSig, params)
}

// stmAggregateVerificationKeyShape and stmAggregateSignatureShape are the
// serde_json forms of mithril-stm 0.13.0's AggregateVerificationKey and
// ConcatenationProof (src/proof_system/concatenation/,
// src/membership_commitment/), ported by way of mithril2pq
// (internal/mithril/stm/codec.go). Mithril: Copyright 2022 Input Output
// (Hong Kong) Ltd., Apache-2.0. Byte arrays are JSON arrays of integers and
// PhantomData is "hasher":null.
var stmAggregateVerificationKeyShape = serdeField{
	kind: serdeObject,
	fields: []serdeField{
		{name: "mt_commitment", kind: serdeObject, fields: []serdeField{
			{name: "root", kind: serdeBytes},
			{name: "nr_leaves", kind: serdeU64},
			{name: "hasher", kind: serdeNull},
		}},
		{name: "total_stake", kind: serdeU64},
	},
}

var stmAggregateSignatureShape = serdeField{
	kind: serdeObject,
	fields: []serdeField{
		{name: "signatures", kind: serdeArray, fields: []serdeField{{
			kind: serdeTuple,
			fields: []serdeField{
				{kind: serdeObject, fields: []serdeField{
					{name: "sigma", kind: serdeBytes},
					{name: "indexes", kind: serdeU64s},
					{name: "signer_index", kind: serdeU64},
				}},
				{kind: serdeTuple, fields: []serdeField{
					{kind: serdeBytes},
					{kind: serdeU64},
				}},
			},
		}}},
		{name: "batch_proof", kind: serdeObject, fields: []serdeField{
			{name: "values", kind: serdeArray, fields: []serdeField{
				{kind: serdeBytes},
			}},
			{name: "indices", kind: serdeU64s},
			{name: "hasher", kind: serdeNull},
		}},
	},
}

func parseSTMAggregateVerificationKey(
	encoded string,
) (*stmAggregateVerificationKey, error) {
	raw, ok := decodePrimaryEncodedBytes(encoded)
	if !ok {
		return nil, errors.New("could not decode aggregate verification key")
	}
	var ret stmAggregateVerificationKey
	if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 && trimmed[0] == '{' {
		clean, err := serdeJSON(raw, &stmAggregateVerificationKeyShape)
		if err != nil {
			return nil, fmt.Errorf("aggregate verification key: %w", err)
		}
		if err := json.Unmarshal(clean, &ret); err != nil {
			return nil, err
		}
		if len(ret.MTCommitment.Root) != blake2b.Size256 {
			return nil, fmt.Errorf(
				"invalid Merkle root length %d, expected %d",
				len(ret.MTCommitment.Root),
				blake2b.Size256,
			)
		}
		if ret.MTCommitment.NrLeaves <= 0 {
			return nil, errors.New("nrLeaves must be positive")
		}
		if _, _, err := stmMerkleTreeDimensions(
			ret.MTCommitment.NrLeaves,
		); err != nil {
			return nil, err
		}
		return &ret, nil
	}
	if len(raw) != 8+blake2b.Size256+8 {
		return nil, fmt.Errorf(
			"invalid aggregate verification key payload length %d, expected %d",
			len(raw), 8+blake2b.Size256+8,
		)
	}
	nrLeaves, err := readUint64BE(raw[0:8])
	if err != nil {
		return nil, err
	}
	totalStake, err := readUint64BE(raw[len(raw)-8:])
	if err != nil {
		return nil, err
	}
	if nrLeaves == 0 {
		return nil, errors.New("nrLeaves must be positive")
	}
	if nrLeaves > stmMaxMerkleLeaves {
		return nil, fmt.Errorf(
			"%w: nrLeaves %d exceeds %d",
			errSTMUnsupportedTreeSize, nrLeaves, stmMaxMerkleLeaves,
		)
	}
	return &stmAggregateVerificationKey{
		MTCommitment: stmMerkleTreeBatchCommitment{
			Root: append([]byte(nil), raw[8:len(raw)-8]...),
			NrLeaves: int(
				nrLeaves,
			), //nolint:gosec // validated against stmMaxMerkleLeaves above
		},
		TotalStake: totalStake,
	}, nil
}

func parseSTMAggregateSignature(
	encoded string,
) (*stmAggregateSignature, error) {
	raw, ok := decodePrimaryEncodedBytes(encoded)
	if !ok {
		return nil, errors.New("could not decode multi-signature")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(raw) {
		return parseSTMAggregateSignatureBytes(raw)
	}
	// The shape check streams, so it holds nothing the counts must bound.
	// The counts run on its output: there every key is exact and unique, so
	// they read the members the decode below reads, where on the raw
	// message encoding/json would match a case-variant alias instead.
	clean, err := serdeJSON(raw, &stmAggregateSignatureShape)
	if err != nil {
		return nil, fmt.Errorf("multi-signature: %w", err)
	}
	if err := validateSTMAggregateSignatureJSON(clean); err != nil {
		return nil, err
	}
	var ret stmAggregateSignature
	if err := json.Unmarshal(clean, &ret); err != nil {
		return nil, err
	}
	if len(ret.Signatures) == 0 {
		return nil, errors.New("aggregate signature has no signatures")
	}
	return &ret, nil
}

func validateSTMAggregateSignatureJSON(raw []byte) error {
	var aggregate struct {
		Signatures json.RawMessage `json:"signatures"`
		BatchProof json.RawMessage `json:"batch_proof"`
	}
	if err := json.Unmarshal(raw, &aggregate); err != nil {
		return err
	}
	remainingIndexes := stmMaxLotteryIndices
	_, err := walkBoundedJSONArray(
		aggregate.Signatures,
		stmMaxSigners,
		"aggregate signatures",
		func(rawSignature json.RawMessage) error {
			var tuple []json.RawMessage
			if _, err := walkBoundedJSONArray(
				rawSignature,
				2,
				"signature tuple fields",
				func(field json.RawMessage) error {
					tuple = append(tuple, field)
					return nil
				},
			); err != nil {
				return err
			}
			if len(tuple) != 2 {
				return fmt.Errorf(
					"expected 2-tuple signature/register entry, got %d fields",
					len(tuple),
				)
			}
			var signature struct {
				Indexes json.RawMessage `json:"indexes"`
			}
			if err := json.Unmarshal(tuple[0], &signature); err != nil {
				return err
			}
			count, err := walkBoundedJSONArray(
				signature.Indexes,
				remainingIndexes,
				"lottery indices",
				nil,
			)
			if err != nil {
				return err
			}
			remainingIndexes -= count
			return nil
		},
	)
	if err != nil {
		return err
	}
	var proof struct {
		Values  json.RawMessage `json:"values"`
		Indices json.RawMessage `json:"indices"`
	}
	if err := json.Unmarshal(aggregate.BatchProof, &proof); err != nil {
		return err
	}
	if _, err := walkBoundedJSONArray(
		proof.Values,
		stmMaxBatchPathValues,
		"batch proof values",
		nil,
	); err != nil {
		return err
	}
	_, err = walkBoundedJSONArray(
		proof.Indices,
		stmMaxSigners,
		"batch proof indices",
		nil,
	)
	return err
}

func parseSTMSignerVerificationKey(encoded string) ([]byte, error) {
	raw, ok := decodePrimaryEncodedBytes(encoded)
	if !ok {
		return nil, errors.New("could not decode signer verification key")
	}
	var ret stmSignerVerificationKey
	if err := json.Unmarshal(raw, &ret); err == nil && len(ret.VK) == 96 {
		return ret.VK, nil
	}
	if len(raw) == 96 {
		return raw, nil
	}
	return nil, fmt.Errorf(
		"invalid signer verification key payload length %d",
		len(raw),
	)
}

// Minimum encoded sizes, mirroring the parsers below: a single signature
// is nrIndexes (8) + sigma (48) + signer index (8); a signature with its
// registered party adds the party length prefix (8), the party entry
// (96-byte key + 8-byte stake) and the signature length prefix (8); each
// aggregate entry is additionally preceded by its own length prefix (8).
const (
	stmMinSingleSignatureSize      = 8 + 48 + 8
	stmClosedRegistrationEntrySize = 96 + 8
	stmMinSigWithPartySize         = 8 + stmClosedRegistrationEntrySize +
		8 + stmMinSingleSignatureSize
	minSigSize = 8 + stmMinSigWithPartySize
)

// parseSTMAggregateSignatureBytes decodes a binary aggregate signature as
// mithril-stm's AggregateSignature::from_bytes does: a payload starting with
// the CBOR v1 version byte is tried as a CBOR envelope first and falls back to
// the legacy type-prefixed layout, where that byte names the SNARK type, which
// is refused.
func parseSTMAggregateSignatureBytes(
	raw []byte,
) (*stmAggregateSignature, error) {
	if len(raw) < 9 {
		return nil, fmt.Errorf(
			"aggregate signature payload too short: need >= 9, got %d",
			len(raw),
		)
	}
	if raw[0] != codecVersionCBORV1 {
		return parseSTMAggregateSignatureLegacy(raw)
	}
	sig, cborErr := parseSTMAggregateSignatureCBOR(raw[1:])
	if cborErr == nil {
		return sig, nil
	}
	if errors.Is(cborErr, errCertificateChainBudget) ||
		errors.Is(cborErr, errSTMUnsupportedProofSystem) {
		return nil, cborErr
	}
	_, legacyErr := parseSTMAggregateSignatureLegacy(raw)
	return nil, fmt.Errorf("%w (CBOR v1 decode: %w)", legacyErr, cborErr)
}

// parseSTMAggregateSignatureLegacy decodes the type-prefixed layout, whose
// concatenation proof follows a zero type byte.
func parseSTMAggregateSignatureLegacy(
	raw []byte,
) (*stmAggregateSignature, error) {
	if raw[0] != 0 {
		return nil, fmt.Errorf(
			"unsupported aggregate signature proof type prefix %d",
			raw[0],
		)
	}
	return parseSTMConcatenationProofLegacy(raw, 1)
}

// parseSTMConcatenationProofLegacy decodes the byte-packed concatenation proof
// that starts at raw[offset].
func parseSTMConcatenationProofLegacy(
	raw []byte,
	offset int,
) (*stmAggregateSignature, error) {
	if offset+8 > len(raw) {
		return nil, fmt.Errorf(
			"concatenation proof payload too short: got %d bytes",
			len(raw)-offset,
		)
	}
	totalSigs, err := readUint64BE(raw[offset : offset+8])
	if err != nil {
		return nil, err
	}
	offset += 8
	if totalSigs > stmMaxSigners {
		return nil, fmt.Errorf(
			"%w: %d signatures exceed limit %d",
			errCertificateChainBudget, totalSigs, stmMaxSigners,
		)
	}
	// Cap the pre-allocation against the remaining payload length to
	// prevent OOM from a malformed totalSigs value.
	remaining := len(raw) - offset
	//nolint:gosec // remaining is non-negative.
	maxSigs := uint64(remaining / minSigSize)
	if totalSigs > maxSigs {
		return nil, fmt.Errorf(
			"totalSigs %d exceeds maximum possible given payload size (%d bytes remaining)",
			totalSigs,
			remaining,
		)
	}
	ret := &stmAggregateSignature{
		Signatures: make([]stmSingleSignatureWithRegisteredParty, 0, totalSigs),
	}
	// The index cap is aggregate, so each signature may only allocate what
	// the signatures before it left over.
	indicesLeft := uint64(stmMaxLotteryIndices)
	for i := range totalSigs {
		if offset+8 > len(raw) {
			return nil, fmt.Errorf(
				"truncated aggregate signature at sig %d offset %d",
				i, offset,
			)
		}
		sizeSigReg, err := readUint64BE(raw[offset : offset+8])
		if err != nil {
			return nil, err
		}
		offset += 8
		//nolint:gosec // offset <= len(raw).
		available := uint64(len(raw) - offset)
		if sizeSigReg > available {
			return nil, errors.New("signature-with-party bytes overflow")
		}
		//nolint:gosec // bounded by available.
		sigRegEnd := offset + int(sizeSigReg)
		sigReg, err := parseSTMSignatureWithRegisteredPartyBytes(
			raw[offset:sigRegEnd],
			indicesLeft,
		)
		if err != nil {
			return nil, err
		}
		indicesLeft -= uint64(len(sigReg.Sig.Indexes))
		ret.Signatures = append(ret.Signatures, *sigReg)
		offset = sigRegEnd
	}
	batchProof, err := parseSTMMerkleBatchPathBytes(raw[offset:])
	if err != nil {
		return nil, err
	}
	ret.BatchProof = *batchProof
	return ret, nil
}

func parseSTMSignatureWithRegisteredPartyBytes(
	raw []byte,
	maxIndexes uint64,
) (*stmSingleSignatureWithRegisteredParty, error) {
	if len(raw) < 8 {
		return nil, fmt.Errorf(
			"signature-with-party payload too short: need >= 8, got %d",
			len(raw),
		)
	}
	regPartySize, err := readUint64BE(raw[0:8])
	if err != nil {
		return nil, err
	}
	regPartyStart := 8
	//nolint:gosec // regPartyStart <= len(raw).
	available := uint64(len(raw) - regPartyStart)
	if regPartySize > available {
		return nil, errors.New("registered party bytes overflow")
	}
	//nolint:gosec // bounded by available.
	regPartyEnd := regPartyStart + int(regPartySize)
	regParty, err := parseSTMClosedRegistrationEntryBytes(
		raw[regPartyStart:regPartyEnd],
	)
	if err != nil {
		return nil, err
	}
	sigLenOffset := regPartyEnd
	if sigLenOffset+8 > len(raw) {
		return nil, fmt.Errorf(
			"signature length prefix overflow at offset %d",
			sigLenOffset,
		)
	}
	sigSize, err := readUint64BE(raw[sigLenOffset : sigLenOffset+8])
	if err != nil {
		return nil, err
	}
	sigStart := sigLenOffset + 8
	//nolint:gosec // sigStart <= len(raw).
	available = uint64(len(raw) - sigStart)
	if sigSize > available {
		return nil, errors.New("single signature bytes overflow")
	}
	//nolint:gosec // bounded by available.
	sigEnd := sigStart + int(sigSize)
	sig, err := parseSTMSingleSignatureBytes(raw[sigStart:sigEnd], maxIndexes)
	if err != nil {
		return nil, err
	}
	return &stmSingleSignatureWithRegisteredParty{
		Sig:      *sig,
		RegParty: *regParty,
	}, nil
}

func parseSTMClosedRegistrationEntryBytes(
	raw []byte,
) (*stmClosedRegistrationEntry, error) {
	if len(raw) < 104 {
		return nil, fmt.Errorf(
			"invalid closed registration entry length %d",
			len(raw),
		)
	}
	stake, err := readUint64BE(raw[96:104])
	if err != nil {
		return nil, err
	}
	return &stmClosedRegistrationEntry{
		VerificationKey: append([]byte(nil), raw[:96]...),
		Stake:           stake,
	}, nil
}

func parseSTMSingleSignatureBytes(
	raw []byte,
	maxIndexes uint64,
) (*STMSingleSignature, error) {
	if len(raw) < 8 {
		return nil, fmt.Errorf(
			"single signature payload too short: need >= 8, got %d",
			len(raw),
		)
	}
	nrIndexes, err := readUint64BE(raw[0:8])
	if err != nil {
		return nil, err
	}
	if nrIndexes > maxIndexes {
		return nil, fmt.Errorf(
			"%w: lottery indices exceed limit %d",
			errCertificateChainBudget, maxIndexes,
		)
	}
	// Each index is 8 bytes; cap pre-allocation against remaining payload.
	//nolint:gosec // non-negative: checked len >= 8.
	remaining := uint64(len(raw) - 8)
	if nrIndexes > remaining/8 {
		return nil, fmt.Errorf(
			"nrIndexes %d exceeds maximum possible given payload size (%d bytes remaining)",
			nrIndexes,
			remaining,
		)
	}
	offset := 8
	indexes := make([]uint64, 0, nrIndexes)
	for range nrIndexes {
		index, err := readUint64BE(raw[offset : offset+8])
		if err != nil {
			return nil, err
		}
		offset += 8
		indexes = append(indexes, index)
	}
	if offset+56 > len(raw) {
		return nil, errors.New("single signature payload too short")
	}
	sigma := append([]byte(nil), raw[offset:offset+48]...)
	offset += 48
	signerIndex, err := readUint64BE(raw[offset : offset+8])
	if err != nil {
		return nil, err
	}
	return &STMSingleSignature{
		Sigma:       sigma,
		Indexes:     indexes,
		SignerIndex: signerIndex,
	}, nil
}

func parseSTMMerkleBatchPathBytes(raw []byte) (*stmMerkleBatchPath, error) {
	if len(raw) < 16 {
		return nil, fmt.Errorf("invalid Merkle batch path length %d", len(raw))
	}
	lenValues, err := readUint64BE(raw[0:8])
	if err != nil {
		return nil, err
	}
	lenIndices, err := readUint64BE(raw[8:16])
	if err != nil {
		return nil, err
	}
	if lenValues > stmMaxBatchPathValues || lenIndices > stmMaxSigners {
		return nil, fmt.Errorf(
			"%w: batch proof has %d values and %d indices",
			errCertificateChainBudget, lenValues, lenIndices,
		)
	}
	// Each value is 32 bytes and each index is 8 bytes; validate that the
	// claimed counts are consistent with the remaining payload length.
	//nolint:gosec // non-negative: checked len >= 16.
	remaining := uint64(len(raw) - 16)
	if lenValues > remaining/32 {
		return nil, fmt.Errorf(
			"lenValues %d exceeds maximum possible given payload size (%d bytes remaining)",
			lenValues,
			remaining,
		)
	}
	afterValues := remaining - lenValues*32
	if lenIndices > afterValues/8 {
		return nil, fmt.Errorf(
			"lenIndices %d exceeds maximum possible given payload size (%d bytes remaining after values)",
			lenIndices,
			afterValues,
		)
	}
	offset := 16
	ret := &stmMerkleBatchPath{
		Values:  make([][]byte, 0, lenValues),
		Indices: make([]int, 0, lenIndices),
	}
	for range lenValues {
		if offset+32 > len(raw) {
			return nil, errors.New("merkle batch path values overflow")
		}
		ret.Values = append(
			ret.Values,
			append([]byte(nil), raw[offset:offset+32]...),
		)
		offset += 32
	}
	for range lenIndices {
		if offset+8 > len(raw) {
			return nil, errors.New("merkle batch path indices overflow")
		}
		index, err := readUint64BE(raw[offset : offset+8])
		if err != nil {
			return nil, err
		}
		offset += 8
		//nolint:gosec // index validated against payload bounds.
		indexInt := int(index)
		ret.Indices = append(ret.Indices, indexInt)
	}
	return ret, nil
}

func validateSTMParameters(params ProtocolParameters) error {
	if params.K == 0 {
		return errors.New("invalid protocol parameter K=0")
	}
	if params.M == 0 {
		return errors.New("invalid protocol parameter M=0")
	}
	if params.K > params.M {
		return fmt.Errorf(
			"invalid protocol parameters K=%d > M=%d",
			params.K,
			params.M,
		)
	}
	if params.M > MaxSTMLotteryCount {
		return fmt.Errorf(
			"invalid protocol parameter M=%d (maximum %d)",
			params.M,
			MaxSTMLotteryCount,
		)
	}
	if math.IsNaN(params.PhiF) || params.PhiF <= 0 || params.PhiF > 1.0 {
		return fmt.Errorf(
			"invalid protocol parameter phi_f=%f (must be in (0, 1])",
			params.PhiF,
		)
	}
	return nil
}

func verifySTMConcatenationProof(
	msg []byte,
	avk *stmAggregateVerificationKey,
	sig *stmAggregateSignature,
	params ProtocolParameters,
) error {
	if err := validateSTMParameters(params); err != nil {
		return err
	}
	msgp := stmConcatenateWithMessage(avk, msg)
	sigs := make([]bls12381.G1Affine, 0, len(sig.Signatures))
	vks := make([]bls12381.G2Affine, 0, len(sig.Signatures))
	leaves := make([]stmClosedRegistrationEntry, 0, len(sig.Signatures))
	uniqueIndices := make(map[uint64]struct{})
	nrIndices := 0

	for _, sigReg := range sig.Signatures {
		if len(sigReg.Sig.Indexes) == 0 {
			return fmt.Errorf(
				"signature claims no lottery indices for signer index %d",
				sigReg.Sig.SignerIndex,
			)
		}
		vk, err := decodeSTMVerificationKey(sigReg.RegParty.VerificationKey)
		if err != nil {
			return fmt.Errorf("decoding signer verification key: %w", err)
		}
		sigma, err := decodeSTMSignature(sigReg.Sig.Sigma)
		if err != nil {
			return fmt.Errorf("decoding signer signature: %w", err)
		}
		for _, index := range sigReg.Sig.Indexes {
			if index >= params.M {
				return fmt.Errorf(
					"lottery index %d exceeds parameter m=%d",
					index,
					params.M,
				)
			}
			ev := stmDenseMapping(sigReg.Sig.Sigma, msgp, index)
			if !stmIsLotteryWon(
				params.PhiF,
				ev,
				sigReg.RegParty.Stake,
				avk.TotalStake,
			) {
				return fmt.Errorf(
					"lottery lost for signer index %d at lottery index %d",
					sigReg.Sig.SignerIndex,
					index,
				)
			}
			uniqueIndices[index] = struct{}{}
			nrIndices++
		}
		sigs = append(sigs, sigma)
		vks = append(vks, vk)
		leaves = append(leaves, sigReg.RegParty)
	}
	if len(uniqueIndices) != nrIndices {
		return errors.New(
			"aggregate signature contains duplicate lottery indices",
		)
	}
	if uint64(nrIndices) < params.K {
		return fmt.Errorf(
			"aggregate signature has %d lottery indices, requires at least %d",
			nrIndices,
			params.K,
		)
	}
	if err := stmVerifyLeavesMembershipFromBatchPath(avk, leaves, &sig.BatchProof); err != nil {
		return fmt.Errorf("verifying Merkle batch proof: %w", err)
	}
	if err := stmVerifyBLSSignatureAggregate(msgp, vks, sigs); err != nil {
		return fmt.Errorf("aggregate signature verification failed: %w", err)
	}
	return nil
}

func stmVerifyBLSSignatureAggregate(
	msg []byte,
	vks []bls12381.G2Affine,
	sigs []bls12381.G1Affine,
) error {
	if len(vks) != len(sigs) || len(vks) == 0 {
		return fmt.Errorf(
			"invalid aggregate inputs: %d keys, %d signatures",
			len(vks),
			len(sigs),
		)
	}
	for idx := range sigs {
		if sigs[idx].IsInfinity() {
			return fmt.Errorf("signature %d is infinity", idx)
		}
		if vks[idx].IsInfinity() {
			return fmt.Errorf("verification key %d is infinity", idx)
		}
	}
	aggregateVK, aggregateSig, err := stmAggregateBLSInputs(vks, sigs)
	if err != nil {
		return err
	}
	msgHash, err := bls12381.HashToG1(msg, stmBLSDomainSeparationTag)
	if err != nil {
		return fmt.Errorf("hash-to-g1: %w", err)
	}
	var negMsgHash bls12381.G1Affine
	negMsgHash.Neg(&msgHash)
	_, _, _, g2 := bls12381.Generators()
	ok, err := bls12381.PairingCheck(
		[]bls12381.G1Affine{aggregateSig, negMsgHash},
		[]bls12381.G2Affine{g2, aggregateVK},
	)
	if err != nil {
		return fmt.Errorf("batch pairing check: %w", err)
	}
	if !ok {
		return errors.New("aggregate BLS signature verification failed")
	}
	return nil
}

func stmAggregateBLSInputs(
	vks []bls12381.G2Affine,
	sigs []bls12381.G1Affine,
) (bls12381.G2Affine, bls12381.G1Affine, error) {
	if len(sigs) == 1 {
		return vks[0], sigs[0], nil
	}
	hasher, err := blake2b.New(16, nil)
	if err != nil {
		return bls12381.G2Affine{}, bls12381.G1Affine{},
			fmt.Errorf("creating aggregate coefficient hash: %w", err)
	}
	for idx := range sigs {
		encoded := sigs[idx].Bytes()
		if _, err := hasher.Write(encoded[:]); err != nil {
			return bls12381.G2Affine{}, bls12381.G1Affine{},
				fmt.Errorf("hashing aggregate signatures: %w", err)
		}
	}
	state, err := hasher.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return bls12381.G2Affine{}, bls12381.G1Affine{},
			fmt.Errorf("saving aggregate coefficient hash: %w", err)
	}

	var aggregateVK bls12381.G2Affine
	var aggregateSig bls12381.G1Affine
	for idx := range sigs {
		coefficientHash, err := blake2b.New(16, nil)
		if err != nil {
			return bls12381.G2Affine{}, bls12381.G1Affine{},
				fmt.Errorf("creating aggregate coefficient hash: %w", err)
		}
		if err := coefficientHash.(encoding.BinaryUnmarshaler).
			UnmarshalBinary(state); err != nil {
			return bls12381.G2Affine{}, bls12381.G1Affine{},
				fmt.Errorf("restoring aggregate coefficient hash: %w", err)
		}
		var indexBytes [8]byte
		binary.BigEndian.PutUint64(indexBytes[:], uint64(idx))
		if _, err := coefficientHash.Write(indexBytes[:]); err != nil {
			return bls12381.G2Affine{}, bls12381.G1Affine{},
				fmt.Errorf("hashing aggregate signature index: %w", err)
		}
		coefficient := new(big.Int).SetBytes(coefficientHash.Sum(nil))
		var weightedVK bls12381.G2Affine
		weightedVK.ScalarMultiplication(&vks[idx], coefficient)
		var weightedSig bls12381.G1Affine
		weightedSig.ScalarMultiplication(&sigs[idx], coefficient)
		if idx == 0 {
			aggregateVK = weightedVK
			aggregateSig = weightedSig
			continue
		}
		aggregateVK.Add(&aggregateVK, &weightedVK)
		aggregateSig.Add(&aggregateSig, &weightedSig)
	}
	return aggregateVK, aggregateSig, nil
}

func decodeSTMSignature(raw []byte) (bls12381.G1Affine, error) {
	var ret bls12381.G1Affine
	if err := ret.Unmarshal(raw); err != nil {
		return bls12381.G1Affine{}, err
	}
	if ret.IsInfinity() {
		return bls12381.G1Affine{}, errors.New("signature is infinity")
	}
	return ret, nil
}

func decodeSTMVerificationKey(raw []byte) (bls12381.G2Affine, error) {
	var ret bls12381.G2Affine
	if err := ret.Unmarshal(raw); err != nil {
		return bls12381.G2Affine{}, err
	}
	if ret.IsInfinity() {
		return bls12381.G2Affine{}, errors.New("verification key is infinity")
	}
	return ret, nil
}

func stmConcatenateWithMessage(
	avk *stmAggregateVerificationKey,
	msg []byte,
) []byte {
	return slices.Concat(msg, avk.MTCommitment.Root)
}

func stmDenseMapping(
	sigma []byte,
	msg []byte,
	index uint64,
) [64]byte {
	h := blake2b.Sum512(
		bytes.Join(
			[][]byte{
				[]byte("map"),
				msg,
				uint64ToLittleEndianBytes(index),
				sigma,
			},
			nil,
		),
	)
	return h
}

func stmVerifyLeavesMembershipFromBatchPath(
	avk *stmAggregateVerificationKey,
	leaves []stmClosedRegistrationEntry,
	proof *stmMerkleBatchPath,
) error {
	// The leaf count comes from the commitment, so it is bounded before any
	// arithmetic derived from it.
	nextPow2, nrNodes, err := stmMerkleTreeDimensions(
		avk.MTCommitment.NrLeaves,
	)
	if err != nil {
		return err
	}
	if len(leaves) == 0 {
		return errors.New("merkle batch proof has no leaves")
	}
	if len(leaves) != len(proof.Indices) {
		return fmt.Errorf(
			"leaf count %d does not match proof index count %d",
			len(leaves),
			len(proof.Indices),
		)
	}
	orderedIndices := append([]int(nil), proof.Indices...)
	for idx, v := range orderedIndices {
		if v < 0 || v >= avk.MTCommitment.NrLeaves {
			return fmt.Errorf(
				"merkle batch proof index %d out of range [0, %d)",
				v, avk.MTCommitment.NrLeaves,
			)
		}
		if idx > 0 && orderedIndices[idx-1] >= v {
			return errors.New("merkle batch proof indices are not sorted")
		}
	}
	for idx := range orderedIndices {
		orderedIndices[idx] += nextPow2 - 1
	}
	hashedLeaves := make([][]byte, 0, len(leaves))
	for _, leaf := range leaves {
		hashedLeaves = append(
			hashedLeaves,
			stmBlake2b256(stmMerkleLeafBytes(leaf)),
		)
	}
	values := proof.Values
	valueOffset := 0
	idx := orderedIndices[0]
	for idx > 0 {
		newHashes := make([][]byte, 0, len(orderedIndices))
		newIndices := make([]int, 0, len(orderedIndices))
		idx = stmParent(idx)
		for i := 0; i < len(orderedIndices); i++ {
			newIndices = append(newIndices, stmParent(orderedIndices[i]))
			if orderedIndices[i]&1 == 0 {
				if valueOffset >= len(values) {
					return errors.New(
						"merkle batch proof ran out of sibling values",
					)
				}
				newHashes = append(
					newHashes,
					stmBlake2b256(
						bytes.Join(
							[][]byte{values[valueOffset], hashedLeaves[i]},
							nil,
						),
					),
				)
				valueOffset++
				continue
			}
			sibling := stmSibling(orderedIndices[i])
			if i < len(orderedIndices)-1 && orderedIndices[i+1] == sibling {
				newHashes = append(
					newHashes,
					stmBlake2b256(
						bytes.Join(
							[][]byte{hashedLeaves[i], hashedLeaves[i+1]},
							nil,
						),
					),
				)
				i++
				continue
			}
			if sibling < nrNodes {
				if valueOffset >= len(values) {
					return errors.New(
						"merkle batch proof ran out of sibling values",
					)
				}
				newHashes = append(
					newHashes,
					stmBlake2b256(
						bytes.Join(
							[][]byte{hashedLeaves[i], values[valueOffset]},
							nil,
						),
					),
				)
				valueOffset++
				continue
			}
			newHashes = append(
				newHashes,
				stmBlake2b256(
					bytes.Join(
						[][]byte{hashedLeaves[i], stmBlake2b256([]byte{0})},
						nil,
					),
				),
			)
		}
		hashedLeaves = newHashes
		orderedIndices = newIndices
	}
	if valueOffset != len(values) {
		return fmt.Errorf(
			"merkle batch proof has %d unused sibling values",
			len(values)-valueOffset,
		)
	}
	if len(hashedLeaves) != 1 ||
		!bytes.Equal(hashedLeaves[0], avk.MTCommitment.Root) {
		return errors.New("merkle batch proof root mismatch")
	}
	return nil
}

func stmMerkleLeafBytes(leaf stmClosedRegistrationEntry) []byte {
	ret := make([]byte, 0, 104)
	ret = append(ret, leaf.VerificationKey...)
	ret = append(ret, uint64ToBigEndianBytes(leaf.Stake)...)
	return ret
}

func stmBlake2b256(data []byte) []byte {
	sum := blake2b.Sum256(data)
	return sum[:]
}

func stmIsLotteryWon(
	phiF float64,
	ev [64]byte,
	stake uint64,
	totalStake uint64,
) bool {
	if math.Abs(phiF-1.0) < f64Epsilon {
		return true
	}
	if totalStake == 0 {
		return false
	}
	evMax := new(big.Int).Lsh(big.NewInt(1), 512)
	evInt := stmBigIntFromLittleEndian(ev[:])
	denominator := new(big.Int).Sub(new(big.Int).Set(evMax), evInt)
	if denominator.Sign() <= 0 {
		return false
	}
	q := new(big.Rat).SetFrac(new(big.Int).Set(evMax), denominator)
	c := new(big.Rat)
	c.SetFloat64(math.Log(1 - phiF))
	w := new(big.Rat).SetFrac(
		new(big.Int).SetUint64(stake),
		new(big.Int).SetUint64(totalStake),
	)
	x := new(big.Rat).Mul(w, c)
	x.Neg(x)
	return stmTaylorComparison(1000, q, x)
}

const f64Epsilon = 2.220446049250313e-16

func stmTaylorComparison(
	bound int,
	cmp *big.Rat,
	x *big.Rat,
) bool {
	newX := new(big.Rat).Set(x)
	phi := big.NewRat(1, 1)
	divisor := big.NewInt(1)
	for range bound {
		phi = new(big.Rat).Add(phi, newX)
		divisor = new(big.Int).Add(divisor, big.NewInt(1))
		newX = new(big.Rat).Quo(
			new(big.Rat).Mul(newX, x),
			new(big.Rat).SetInt(divisor),
		)
		errorTerm := stmAbsRat(newX)
		errorTerm.Mul(errorTerm, big.NewRat(3, 1))
		if cmp.Cmp(new(big.Rat).Add(phi, errorTerm)) > 0 {
			return false
		}
		if cmp.Cmp(new(big.Rat).Sub(phi, errorTerm)) < 0 {
			return true
		}
	}
	return false
}

func stmAbsRat(v *big.Rat) *big.Rat {
	if v.Sign() >= 0 {
		return new(big.Rat).Set(v)
	}
	return new(big.Rat).Neg(v)
}

func stmBigIntFromLittleEndian(raw []byte) *big.Int {
	reversed := make([]byte, len(raw))
	for idx := range raw {
		reversed[len(raw)-1-idx] = raw[idx]
	}
	return new(big.Int).SetBytes(reversed)
}

// stmMerkleTreeDimensions returns the leaf count padded to a power of two and
// the tree's node count. nrLeaves is bounded to [1, stmMaxMerkleLeaves] first,
// so the unsigned arithmetic cannot overflow and narrowing to int is lossless.
func stmMerkleTreeDimensions(nrLeaves int) (int, int, error) {
	if nrLeaves <= 0 || nrLeaves > stmMaxMerkleLeaves {
		return 0, 0, fmt.Errorf(
			"%w: nrLeaves %d outside [1, %d]",
			errSTMUnsupportedTreeSize, nrLeaves, stmMaxMerkleLeaves,
		)
	}
	leaves := uint64(nrLeaves)
	nextPow2 := uint64(1) << bits.Len64(leaves-1)
	return int(nextPow2), int(leaves + nextPow2 - 1), nil //nolint:gosec // bounded above
}

func stmParent(idx int) int {
	return (idx - 1) / 2
}

func stmSibling(idx int) int {
	if idx&1 == 0 {
		return idx - 1
	}
	return idx + 1
}

func uint64ToLittleEndianBytes(v uint64) []byte {
	ret := make([]byte, 8)
	binary.LittleEndian.PutUint64(ret, v)
	return ret
}

func readUint64BE(raw []byte) (uint64, error) {
	if len(raw) < 8 {
		return 0, fmt.Errorf("need 8 bytes, got %d", len(raw))
	}
	return binary.BigEndian.Uint64(raw[:8]), nil
}
