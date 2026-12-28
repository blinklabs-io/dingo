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
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/internal/httpuseragent"
)

// Beacon represents a Cardano chain position at a specific epoch
// and immutable file number.
type Beacon struct {
	Epoch               uint64 `json:"epoch"`
	ImmutableFileNumber uint64 `json:"immutable_file_number"`
}

// CardanoTransactionsBeacon represents a Cardano chain position at a
// specific epoch and block number, used by the CardanoTransactions
// signed entity type.
type CardanoTransactionsBeacon struct {
	Epoch       uint64 `json:"epoch"`
	BlockNumber uint64 `json:"block_number"`
}

// SnapshotBase contains the fields shared by both the list and
// detail snapshot responses from the Mithril aggregator.
type SnapshotBase struct {
	Digest               string   `json:"digest"`
	Network              string   `json:"network"`
	Beacon               Beacon   `json:"beacon"`
	CertificateHash      string   `json:"certificate_hash"`
	Size                 int64    `json:"size"`
	AncillarySize        int64    `json:"ancillary_size"`
	CreatedAt            string   `json:"created_at"`
	Locations            []string `json:"locations"`
	AncillaryLocations   []string `json:"ancillary_locations"`
	CompressionAlgorithm string   `json:"compression_algorithm"`
	CardanoNodeVersion   string   `json:"cardano_node_version"`
}

// CreatedAtTime parses the CreatedAt string into a time.Time
// value.
func (s *SnapshotBase) CreatedAtTime() (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, s.CreatedAt)
	if err != nil {
		return time.Time{}, fmt.Errorf(
			"parsing SnapshotBase.CreatedAt: %w",
			err,
		)
	}
	return t, nil
}

// SnapshotListItem represents a snapshot entry returned by the
// aggregator's list endpoint (GET /artifact/snapshots).
type SnapshotListItem struct {
	SnapshotBase
}

// MithrilStakeDistributionListItem represents a Mithril stake distribution
// artifact entry returned by the aggregator.
type MithrilStakeDistributionListItem struct {
	Hash                 string   `json:"hash"`
	CertificateHash      string   `json:"certificate_hash"`
	CreatedAt            string   `json:"created_at"`
	Locations            []string `json:"locations"`
	CompressionAlgorithm string   `json:"compression_algorithm"`
	Epoch                uint64   `json:"epoch"`
}

// MithrilStakeDistributionParty represents a Mithril signer and its associated
// stake and verification key in the certified stake distribution.
type MithrilStakeDistributionParty struct {
	PartyID         string `json:"party_id"`
	Stake           uint64 `json:"stake"`
	VerificationKey string `json:"verification_key"`
}

// VerificationKeyBytes decodes the signer's verification key from its encoded
// string representation.
func (p *MithrilStakeDistributionParty) VerificationKeyBytes() ([]byte, error) {
	if p == nil || p.VerificationKey == "" {
		return nil, errors.New("verification key is empty")
	}
	ret, ok := decodePrimaryEncodedBytes(p.VerificationKey)
	if !ok {
		return nil, errors.New("could not decode signer verification key")
	}
	return ret, nil
}

// MithrilStakeDistribution represents a downloaded Mithril stake distribution
// artifact.
type MithrilStakeDistribution struct {
	Hash            string                          `json:"hash"`
	CertificateHash string                          `json:"certificate_hash"`
	Epoch           uint64                          `json:"epoch"`
	Signers         []MithrilStakeDistributionParty `json:"signers"`
}

// CardanoStakeDistributionListItem represents a Cardano stake distribution
// artifact entry returned by the aggregator.
type CardanoStakeDistributionListItem struct {
	Hash                 string   `json:"hash"`
	CertificateHash      string   `json:"certificate_hash"`
	CreatedAt            string   `json:"created_at"`
	Locations            []string `json:"locations"`
	CompressionAlgorithm string   `json:"compression_algorithm"`
	Epoch                uint64   `json:"epoch"`
}

// CardanoStakeDistributionParty represents a stake pool and stake value in a
// certified Cardano stake distribution artifact.
type CardanoStakeDistributionParty struct {
	PoolID string `json:"pool_id"`
	Stake  uint64 `json:"stake"`
}

// CardanoStakeDistribution represents a downloaded Cardano stake distribution
// artifact.
type CardanoStakeDistribution struct {
	Hash            string                          `json:"hash"`
	CertificateHash string                          `json:"certificate_hash"`
	Epoch           uint64                          `json:"epoch"`
	Pools           []CardanoStakeDistributionParty `json:"pools"`
}

// ProtocolParameters represents the Mithril protocol parameters
// used during signing.
type ProtocolParameters struct {
	K    uint64  `json:"k"`
	M    uint64  `json:"m"`
	PhiF float64 `json:"phi_f"`
}

// Validate reports whether the parameters can drive a signing lottery.
func (p ProtocolParameters) Validate() error {
	return validateSTMParameters(p)
}

// ComputeHash matches the upstream Mithril protocol-parameters hash.
func (p ProtocolParameters) ComputeHash() string {
	hasher := sha256.New()
	hasher.Write(uint64ToBigEndianBytes(p.K))
	hasher.Write(uint64ToBigEndianBytes(p.M))
	hasher.Write(uint32ToBigEndianBytes(phiFU8F24Bits(p.PhiF)))
	return hex.EncodeToString(hasher.Sum(nil))
}

// phiFU8F24Bits returns the bits of fixed's U8F24::from_num(phi) in a
// release build: phi times 2^24, rounded to nearest with ties to even, with
// only its low 32 bits kept when it is outside the 8.24 range. Go leaves an
// out-of-range float-to-integer conversion to the platform, so the
// wrapping is done in floating point, where math.Mod is exact. Rust panics
// on a phi that is not finite; this returns 0. A phi_f outside (0, 1]
// never verifies: verifySTMConcatenationProof rejects it.
func phiFU8F24Bits(phi float64) uint32 {
	// Scaling by a power of two is exact unless it overflows, and a phi
	// that large is a multiple of 2^32 once scaled.
	scaled := math.RoundToEven(phi * (1 << 24))
	if math.IsInf(scaled, 0) || math.IsNaN(scaled) {
		return 0
	}
	w := math.Mod(scaled, 1<<32)
	if w < 0 {
		w += 1 << 32
	}
	return uint32(w)
}

// StakeDistributionParty represents a signer in the certificate
// metadata with their party ID and stake.
type StakeDistributionParty struct {
	PartyID string `json:"party_id"`
	Stake   uint64 `json:"stake"`
}

// ComputeHash matches the upstream Mithril signer hash used in certificate
// metadata hashing.
func (p StakeDistributionParty) ComputeHash() string {
	hasher := sha256.New()
	hasher.Write([]byte(p.PartyID))
	hasher.Write(uint64ToBigEndianBytes(p.Stake))
	return hex.EncodeToString(hasher.Sum(nil))
}

// CertificateMetadata holds the metadata section of a certificate.
type CertificateMetadata struct {
	Network     string                   `json:"network"`
	Version     string                   `json:"version"`
	Parameters  ProtocolParameters       `json:"parameters"`
	InitiatedAt string                   `json:"initiated_at"`
	SealedAt    string                   `json:"sealed_at"`
	Signers     []StakeDistributionParty `json:"signers"`
}

// MarshalJSON writes signers as an array even when there are none: Mithril
// decodes them into a Vec, which rejects null.
func (m CertificateMetadata) MarshalJSON() ([]byte, error) {
	type plain CertificateMetadata
	out := plain(m)
	if out.Signers == nil {
		out.Signers = []StakeDistributionParty{}
	}
	return json.Marshal(out)
}

// UnmarshalJSON bounds the signer collection while it is decoded. The
// certificate body limit bounds serialized bytes, but a JSON array of tiny
// objects expands into a much larger slice of Go structs before a caller can
// inspect its length.
func (m *CertificateMetadata) UnmarshalJSON(data []byte) error {
	var wire struct {
		Network     string             `json:"network"`
		Version     string             `json:"version"`
		Parameters  ProtocolParameters `json:"parameters"`
		InitiatedAt string             `json:"initiated_at"`
		SealedAt    string             `json:"sealed_at"`
		Signers     json.RawMessage    `json:"signers"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	var signers []StakeDistributionParty
	if len(wire.Signers) > 0 {
		_, err := walkBoundedJSONArray(
			wire.Signers,
			stmMaxSigners,
			"certificate signers",
			func(raw json.RawMessage) error {
				var signer StakeDistributionParty
				if err := json.Unmarshal(raw, &signer); err != nil {
					return err
				}
				signers = append(signers, signer)
				return nil
			},
		)
		if err != nil {
			return err
		}
	}
	*m = CertificateMetadata{
		Network:     wire.Network,
		Version:     wire.Version,
		Parameters:  wire.Parameters,
		InitiatedAt: wire.InitiatedAt,
		SealedAt:    wire.SealedAt,
		Signers:     signers,
	}
	return nil
}

// ComputeHash matches the upstream Mithril certificate-metadata hash.
func (m CertificateMetadata) ComputeHash() (string, error) {
	hasher := sha256.New()
	hasher.Write([]byte(m.Network))
	hasher.Write([]byte(m.Version))
	hasher.Write([]byte(m.Parameters.ComputeHash()))
	initiatedAt, err := chronoUnixNanos(m.InitiatedAt)
	if err != nil {
		return "", fmt.Errorf("parsing initiated_at: %w", err)
	}
	sealedAt, err := chronoUnixNanos(m.SealedAt)
	if err != nil {
		return "", fmt.Errorf("parsing sealed_at: %w", err)
	}
	hasher.Write(int64ToBigEndianBytes(initiatedAt))
	hasher.Write(int64ToBigEndianBytes(sealedAt))
	for _, signer := range m.Signers {
		hasher.Write([]byte(signer.ComputeHash()))
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

// ProtocolMessage represents the protocol message included in a
// certificate.
type ProtocolMessage struct {
	MessageParts map[string]string `json:"message_parts"`
	// HashScheme selects how ComputeHash digests the message: empty or
	// "legacy" for the original scheme, "rigid" for the fixed-layout scheme.
	HashScheme string `json:"hash_scheme,omitempty"`
}

// MarshalJSON writes message parts as an object even when there are none:
// Mithril decodes them into a map, which rejects null.
func (p ProtocolMessage) MarshalJSON() ([]byte, error) {
	parts := p.MessageParts
	if parts == nil {
		parts = map[string]string{}
	}
	scheme := p.HashScheme
	if scheme == hashSchemeLegacy {
		scheme = ""
	}
	return json.Marshal(struct {
		MessageParts map[string]string `json:"message_parts"`
		HashScheme   string            `json:"hash_scheme,omitempty"`
	}{parts, scheme})
}

// UnmarshalJSON decodes the message parts, failing once they exceed
// maxProtocolMessageParts entries.
func (p *ProtocolMessage) UnmarshalJSON(data []byte) error {
	var aux struct {
		MessageParts boundedMessageParts `json:"message_parts"`
		HashScheme   string              `json:"hash_scheme"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	p.MessageParts = aux.MessageParts
	p.HashScheme = aux.HashScheme
	return nil
}

// boundedMessageParts decodes a JSON object one entry at a time, so an
// oversized object is rejected before the map holds it. A certificate's map
// is retained for the whole chain walk, and a map entry costs several times
// the few JSON bytes that declare it, so the body byte budget alone does not
// bound the retained heap.
type boundedMessageParts map[string]string

func (m *boundedMessageParts) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok == nil {
		*m = nil
		return nil
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return errors.New("message_parts is not a JSON object")
	}
	parts := make(map[string]string)
	for dec.More() {
		if len(parts) >= maxProtocolMessageParts {
			return fmt.Errorf(
				"%w: message parts exceed limit %d",
				errCertificateChainBudget,
				maxProtocolMessageParts,
			)
		}
		keyTok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := keyTok.(string)
		if !ok {
			return errors.New("message_parts key is not a string")
		}
		var value string
		if err := dec.Decode(&value); err != nil {
			return fmt.Errorf("message part %q: %w", key, err)
		}
		parts[key] = value
	}
	*m = parts
	return nil
}

// ComputeHash matches the upstream Mithril protocol-message hash for the
// message's hash scheme.
func (p ProtocolMessage) ComputeHash() string {
	if p.HashScheme == hashSchemeRigid {
		return p.computeRigidHash()
	}
	return hex.EncodeToString(p.legacyDigest(nil))
}

// legacyDigest hashes the message parts in upstream enum order, leaving out
// the keys in skip.
func (p ProtocolMessage) legacyDigest(skip []string) []byte {
	hasher := sha256.New()
	seenKeys := make(map[string]struct{}, len(p.MessageParts))
	for _, key := range protocolMessageHashOrder {
		value, ok := p.MessageParts[key]
		if !ok || slices.Contains(skip, key) {
			continue
		}
		hasher.Write([]byte(key))
		hasher.Write([]byte(value))
		seenKeys[key] = struct{}{}
	}
	remainingKeys := make([]string, 0, len(p.MessageParts)-len(seenKeys))
	for key := range p.MessageParts {
		if _, ok := seenKeys[key]; ok || slices.Contains(skip, key) {
			continue
		}
		remainingKeys = append(remainingKeys, key)
	}
	slices.Sort(remainingKeys)
	for _, key := range remainingKeys {
		hasher.Write([]byte(key))
		hasher.Write([]byte(p.MessageParts[key]))
	}
	return hasher.Sum(nil)
}

var protocolMessageHashOrder = []string{
	"snapshot_digest",
	"cardano_transactions_merkle_root",
	"cardano_blocks_transactions_merkle_root",
	"next_aggregate_verification_key",
	"next_protocol_parameters",
	"current_epoch",
	"latest_block_number",
	"cardano_blocks_transactions_block_number_offset",
	"cardano_stake_distribution_epoch",
	"cardano_stake_distribution_merkle_root",
	"cardano_database_merkle_root",
	"next_aggregate_verification_key_snark",
}

// SignedEntityType represents the type and parameters of the signed
// entity in a certificate. The JSON representation uses a tagged
// union where the key is the entity type name.
type SignedEntityType struct {
	raw json.RawMessage
}

const (
	signedEntityTypeMithrilStakeDistribution  = SignedEntityKindMithrilStakeDistribution
	signedEntityTypeCardanoStakeDistribution  = SignedEntityKindCardanoStakeDistribution
	signedEntityTypeCardanoImmutableFilesFull = "CardanoImmutableFilesFull"
	signedEntityTypeCardanoTransactions       = SignedEntityKindCardanoTransactions
	signedEntityTypeCardanoBlocksTransactions = "CardanoBlocksTransactions"
	signedEntityTypeCardanoDatabase           = SignedEntityKindCardanoDatabase
)

// UnmarshalJSON implements json.Unmarshaler for SignedEntityType.
func (s *SignedEntityType) UnmarshalJSON(data []byte) error {
	s.raw = make(json.RawMessage, len(data))
	copy(s.raw, data)
	return nil
}

// MarshalJSON implements json.Marshaler for SignedEntityType.
func (s SignedEntityType) MarshalJSON() ([]byte, error) {
	if s.raw == nil {
		return []byte("null"), nil
	}
	return s.raw, nil
}

// Raw returns the raw JSON of the signed entity type.
func (s *SignedEntityType) Raw() json.RawMessage {
	return s.raw
}

// Kind returns the tagged union key for the signed entity type.
func (s *SignedEntityType) Kind() (string, error) {
	if s == nil || s.raw == nil {
		return "", errors.New("signed entity type is nil")
	}
	key, _, err := s.singleEntry()
	if err != nil {
		return "", err
	}
	return key, nil
}

func (s *SignedEntityType) beaconForType(typeName string) *Beacon {
	if s == nil || s.raw == nil {
		return nil
	}
	key, raw, err := s.singleEntry()
	if err != nil || key != typeName {
		return nil
	}
	var beacon Beacon
	if err := json.Unmarshal(raw, &beacon); err != nil {
		return nil
	}
	return &beacon
}

func (s *SignedEntityType) epochBeaconForType(typeName string) *Beacon {
	if s == nil || s.raw == nil {
		return nil
	}
	key, raw, err := s.singleEntry()
	if err != nil || key != typeName {
		return nil
	}
	var epoch uint64
	if err := json.Unmarshal(raw, &epoch); err != nil {
		return nil
	}
	return &Beacon{Epoch: epoch}
}

// singleEntry reads only the tagged union's one permitted entry. Rejecting a
// second key before decoding its value prevents a large attacker-controlled
// object from expanding into a Go map before the shape check fails.
func (s *SignedEntityType) singleEntry() (string, json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(s.raw))
	token, err := decoder.Token()
	if err != nil {
		return "", nil, fmt.Errorf("parsing signed entity type: %w", err)
	}
	delim, ok := token.(json.Delim)
	if !ok || delim != '{' {
		return "", nil, errors.New("signed entity type is not a JSON object")
	}
	if !decoder.More() {
		return "", nil, errors.New(
			"signed entity type must contain exactly one key, got 0",
		)
	}
	keyToken, err := decoder.Token()
	if err != nil {
		return "", nil, fmt.Errorf("parsing signed entity type key: %w", err)
	}
	key, ok := keyToken.(string)
	if !ok {
		return "", nil, errors.New("signed entity type key is not a string")
	}
	var raw json.RawMessage
	if err := decoder.Decode(&raw); err != nil {
		return "", nil, fmt.Errorf("parsing signed entity type value: %w", err)
	}
	if decoder.More() {
		return "", nil, errors.New(
			"signed entity type must contain exactly one key, got at least 2",
		)
	}
	if _, err := decoder.Token(); err != nil {
		return "", nil, fmt.Errorf("parsing signed entity type: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return "", nil, errors.New(
				"signed entity type has trailing JSON data",
			)
		}
		return "", nil, fmt.Errorf("parsing signed entity type: %w", err)
	}
	return key, raw, nil
}

func (s *SignedEntityType) feedHash(hasher hash.Hash) error {
	if s == nil {
		return errors.New("signed entity type is nil")
	}
	kind, err := s.Kind()
	if err != nil {
		return err
	}
	switch kind {
	case signedEntityTypeMithrilStakeDistribution:
		beacon := s.MithrilStakeDistribution()
		if beacon == nil {
			return fmt.Errorf("cannot parse beacon for %s", kind)
		}
		hasher.Write(uint64ToBigEndianBytes(beacon.Epoch))
	case signedEntityTypeCardanoStakeDistribution:
		beacon := s.CardanoStakeDistribution()
		if beacon == nil {
			return fmt.Errorf("cannot parse beacon for %s", kind)
		}
		hasher.Write(uint64ToBigEndianBytes(beacon.Epoch))
	case signedEntityTypeCardanoImmutableFilesFull:
		beacon := s.CardanoImmutableFilesFull()
		if beacon == nil {
			return fmt.Errorf("cannot parse beacon for %s", kind)
		}
		hasher.Write(uint64ToBigEndianBytes(beacon.Epoch))
		hasher.Write(uint64ToBigEndianBytes(beacon.ImmutableFileNumber))
	case signedEntityTypeCardanoTransactions:
		beacon := s.CardanoTransactions()
		if beacon == nil {
			return fmt.Errorf("cannot parse beacon for %s", kind)
		}
		hasher.Write(uint64ToBigEndianBytes(beacon.Epoch))
		hasher.Write(uint64ToBigEndianBytes(beacon.BlockNumber))
	case signedEntityTypeCardanoBlocksTransactions:
		_, raw, err := s.singleEntry()
		if err != nil {
			return err
		}
		vals, err := signedEntityU64s(raw, 3)
		if err != nil {
			return fmt.Errorf("cannot parse beacon for %s: %w", kind, err)
		}
		// Mithril prefixes this variant with its entity type id, 5, as a
		// u16; the older variants hash their beacon alone.
		hasher.Write([]byte{0, 5})
		for _, v := range vals {
			hasher.Write(uint64ToBigEndianBytes(v))
		}
	case signedEntityTypeCardanoDatabase:
		beacon := s.CardanoDatabase()
		if beacon == nil {
			return fmt.Errorf("cannot parse beacon for %s", kind)
		}
		hasher.Write(uint64ToBigEndianBytes(beacon.Epoch))
		hasher.Write(uint64ToBigEndianBytes(beacon.ImmutableFileNumber))
	default:
		return fmt.Errorf("unsupported signed entity type: %s", kind)
	}
	return nil
}

func uint64ToBigEndianBytes(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

func uint32ToBigEndianBytes(v uint32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, v)
	return b
}

func int64ToBigEndianBytes(v int64) []byte {
	b := make([]byte, 8)
	//nolint:gosec // Intentional bit-pattern reinterpretation for serialization.
	vU64 := uint64(v)
	binary.BigEndian.PutUint64(b, vU64)
	return b
}

// CardanoImmutableFilesFull attempts to parse the signed entity
// as a CardanoImmutableFilesFull beacon. Returns nil if the entity
// type does not match.
func (s *SignedEntityType) CardanoImmutableFilesFull() *Beacon {
	return s.beaconForType(signedEntityTypeCardanoImmutableFilesFull)
}

// CardanoDatabase attempts to parse the signed entity as a
// CardanoDatabase beacon. Returns nil if the entity type does not
// match.
func (s *SignedEntityType) CardanoDatabase() *Beacon {
	return s.beaconForType(signedEntityTypeCardanoDatabase)
}

// MithrilStakeDistribution attempts to parse the signed entity as a
// MithrilStakeDistribution beacon. Returns nil if the entity type does not
// match.
func (s *SignedEntityType) MithrilStakeDistribution() *Beacon {
	if beacon := s.epochBeaconForType(signedEntityTypeMithrilStakeDistribution); beacon != nil {
		return beacon
	}
	return s.beaconForType(signedEntityTypeMithrilStakeDistribution)
}

// CardanoStakeDistribution attempts to parse the signed entity as a
// CardanoStakeDistribution beacon. Returns nil if the entity type does not
// match.
func (s *SignedEntityType) CardanoStakeDistribution() *Beacon {
	if beacon := s.epochBeaconForType(signedEntityTypeCardanoStakeDistribution); beacon != nil {
		return beacon
	}
	return s.beaconForType(signedEntityTypeCardanoStakeDistribution)
}

// CardanoTransactions attempts to parse the signed entity as a
// CardanoTransactions beacon containing epoch and block_number.
// Returns nil if the entity type does not match.
func (s *SignedEntityType) CardanoTransactions() *CardanoTransactionsBeacon {
	if s == nil || s.raw == nil {
		return nil
	}
	key, raw, err := s.singleEntry()
	if err != nil || key != signedEntityTypeCardanoTransactions {
		return nil
	}
	// A tuple variant, (Epoch, BlockNumber), which serde writes as an array.
	vals, err := signedEntityU64s(raw, 2)
	if err != nil {
		return nil
	}
	return &CardanoTransactionsBeacon{Epoch: vals[0], BlockNumber: vals[1]}
}

// signedEntityU64s decodes a JSON array of exactly n u64 values.
func signedEntityU64s(raw json.RawMessage, n int) ([]uint64, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	// Decoding into []json.Number would accept a quoted number, which
	// Mithril's u64 rejects; with UseNumber a JSON number decodes as
	// json.Number and a string as string.
	var items []any
	if err := dec.Decode(&items); err != nil {
		return nil, err
	}
	if len(items) != n {
		return nil, fmt.Errorf("want %d values, got %d", n, len(items))
	}
	vals := make([]uint64, n)
	for i, item := range items {
		num, ok := item.(json.Number)
		if !ok {
			return nil, fmt.Errorf("value %d is not a number", i)
		}
		v, err := strconv.ParseUint(string(num), 10, 64)
		if err != nil {
			return nil, err
		}
		vals[i] = v
	}
	return vals, nil
}

// Certificate represents a Mithril certificate as returned by the
// aggregator's certificate endpoint (GET /certificate/{hash}).
type Certificate struct {
	Hash                     string              `json:"hash"`
	PreviousHash             string              `json:"previous_hash"`
	Epoch                    uint64              `json:"epoch"`
	SignedEntityType         SignedEntityType    `json:"signed_entity_type"`
	Metadata                 CertificateMetadata `json:"metadata"`
	ProtocolMessage          ProtocolMessage     `json:"protocol_message"`
	SignedMessage            string              `json:"signed_message"`
	AggregateVerificationKey string              `json:"aggregate_verification_key"`
	MultiSignature           string              `json:"multi_signature"`
	GenesisSignature         string              `json:"genesis_signature"`
}

// IsGenesis returns true if the certificate was signed with a
// genesis signature rather than a multi-signature.
func (c *Certificate) IsGenesis() bool {
	return c.GenesisSignature != ""
}

// IsChainingToItself returns true if this certificate's hash
// equals its previous hash (i.e., it is the root of the chain).
// Returns false if either hash is empty to avoid treating
// malformed certificates as root.
func (c *Certificate) IsChainingToItself() bool {
	return c.Hash != "" && c.Hash == c.PreviousHash
}

// AggregateVerificationKeyBytes decodes the aggregate verification key from
// its encoded string representation.
func (c *Certificate) AggregateVerificationKeyBytes() ([]byte, error) {
	if c == nil || c.AggregateVerificationKey == "" {
		return nil, errors.New("aggregate verification key is empty")
	}
	ret, ok := decodePrimaryEncodedBytes(c.AggregateVerificationKey)
	if !ok {
		return nil, errors.New("could not decode aggregate verification key")
	}
	return ret, nil
}

// MultiSignatureBytes decodes the multi-signature from its encoded string
// representation.
func (c *Certificate) MultiSignatureBytes() ([]byte, error) {
	if c == nil || c.MultiSignature == "" {
		return nil, errors.New("multi-signature is empty")
	}
	ret, ok := decodePrimaryEncodedBytes(c.MultiSignature)
	if !ok {
		return nil, errors.New("could not decode multi-signature")
	}
	return ret, nil
}

// ComputeHash matches the upstream Mithril certificate hash.
func (c *Certificate) ComputeHash() (string, error) {
	if c == nil {
		return "", errors.New("certificate is nil")
	}
	metadataHash, err := c.Metadata.ComputeHash()
	if err != nil {
		return "", fmt.Errorf("computing certificate metadata hash: %w", err)
	}
	hasher := sha256.New()
	hasher.Write([]byte(c.PreviousHash))
	hasher.Write(uint64ToBigEndianBytes(c.Epoch))
	hasher.Write([]byte(metadataHash))
	hasher.Write([]byte(c.ProtocolMessage.ComputeHash()))
	hasher.Write([]byte(c.SignedMessage))
	hasher.Write([]byte(c.AggregateVerificationKey))
	if c.IsGenesis() {
		hasher.Write([]byte(c.GenesisSignature))
	} else {
		if err := c.SignedEntityType.feedHash(hasher); err != nil {
			return "", fmt.Errorf("hashing signed entity type: %w", err)
		}
		hasher.Write([]byte(c.MultiSignature))
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

// NetworkConfig describes the Mithril trust endpoints for a specific Cardano
// network.
type NetworkConfig struct {
	AggregatorURL               string
	GenesisVerificationKeyURL   string
	AncillaryVerificationKeyURL string
}

// Default network configuration for each supported Cardano network. The
// verification key URLs follow the official Mithril network configurations.
var defaultNetworkConfigs = map[string]NetworkConfig{
	"mainnet": {
		AggregatorURL:               "https://aggregator.release-mainnet.api.mithril.network/aggregator",
		GenesisVerificationKeyURL:   "https://raw.githubusercontent.com/IntersectMBO/mithril/main/mithril-infra/configuration/release-mainnet/genesis.vkey",
		AncillaryVerificationKeyURL: "https://raw.githubusercontent.com/IntersectMBO/mithril/main/mithril-infra/configuration/release-mainnet/ancillary.vkey",
	},
	"preprod": {
		AggregatorURL:               "https://aggregator.release-preprod.api.mithril.network/aggregator",
		GenesisVerificationKeyURL:   "https://raw.githubusercontent.com/IntersectMBO/mithril/main/mithril-infra/configuration/release-preprod/genesis.vkey",
		AncillaryVerificationKeyURL: "https://raw.githubusercontent.com/IntersectMBO/mithril/main/mithril-infra/configuration/release-preprod/ancillary.vkey",
	},
	"preview": {
		AggregatorURL:               "https://aggregator.pre-release-preview.api.mithril.network/aggregator",
		GenesisVerificationKeyURL:   "https://raw.githubusercontent.com/IntersectMBO/mithril/main/mithril-infra/configuration/pre-release-preview/genesis.vkey",
		AncillaryVerificationKeyURL: "https://raw.githubusercontent.com/IntersectMBO/mithril/main/mithril-infra/configuration/pre-release-preview/ancillary.vkey",
	},
}

// AcceptedNetworks returns the recognized Mithril network identifiers.
// It is the single source for network-name validation: path-safety checks
// on aggregator-supplied snapshot metadata verify parity against it.
func AcceptedNetworks() []string {
	networks := make([]string, 0, len(defaultNetworkConfigs))
	for network := range defaultNetworkConfigs {
		networks = append(networks, network)
	}
	slices.Sort(networks)
	return networks
}

// NetworkConfigForNetwork returns the default Mithril network configuration
// for the given network name, or an error if the network is not recognized.
func NetworkConfigForNetwork(network string) (NetworkConfig, error) {
	cfg, ok := defaultNetworkConfigs[network]
	if !ok {
		return NetworkConfig{}, fmt.Errorf(
			"no default Mithril network config for network %q",
			network,
		)
	}
	return cfg, nil
}

// AggregatorURLForNetwork returns the default aggregator URL for the
// given network name, or an error if the network is not recognized.
func AggregatorURLForNetwork(network string) (string, error) {
	cfg, err := NetworkConfigForNetwork(network)
	if err != nil {
		return "", err
	}
	return cfg.AggregatorURL, nil
}

// Client is an HTTP client for the Mithril aggregator REST API.
type Client struct {
	aggregatorURL     string
	httpClient        *http.Client
	allowInsecureHTTP bool
}

// ClientOption is a functional option for configuring a Client.
type ClientOption func(*Client)

// WithAllowInsecureHTTP permits the client to send requests to a plain-HTTP
// aggregator or local/private address. By default, NewClient's aggregatorURL
// and every request it issues must use HTTPS and resolve to public addresses;
// this is an explicit escape hatch for local development and tests (e.g.
// against an httptest server) and should not be set in production.
func WithAllowInsecureHTTP() ClientOption {
	return func(c *Client) {
		c.allowInsecureHTTP = true
	}
}

// NewClient creates a new Mithril aggregator API client.
// The aggregatorURL should be the base URL of the aggregator
// (e.g., "https://aggregator.release-preprod.api.mithril.network/aggregator").
func NewClient(
	aggregatorURL string,
	opts ...ClientOption,
) *Client {
	c := &Client{
		aggregatorURL: strings.TrimRight(aggregatorURL, "/"),
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.httpClient == nil {
		c.httpClient = newMithrilHTTPClient(
			aggregatorRequestTimeout,
			c.allowInsecureHTTP,
		)
	}
	return c
}

// aggregatorRequestTimeout bounds each aggregator API request. Artifact
// downloads run on their own client with no per-request timeout.
const aggregatorRequestTimeout = 30 * time.Second

// aggregatorHTTPClient shares base's transport and redirect policy with the
// aggregator client while keeping its per-request timeout, which base (built
// for long artifact downloads) does not carry.
func aggregatorHTTPClient(base *http.Client) *http.Client {
	client := *base
	client.Timeout = aggregatorRequestTimeout
	return &client
}

// newMithrilClient constructs a Client, applying WithAllowInsecureHTTP
// when allowInsecureHTTP is set. It centralizes the option plumbing
// shared by every BootstrapConfig/SyncConfig call site so callers don't
// each re-derive a ClientOption slice from a bool.
func newMithrilClient(aggregatorURL string, allowInsecureHTTP bool) *Client {
	if allowInsecureHTTP {
		return NewClient(aggregatorURL, WithAllowInsecureHTTP())
	}
	return NewClient(aggregatorURL)
}

// requireSecureURL rejects a non-HTTPS rawURL. allowInsecureHTTP widens
// that to also accept http, and only http — a malformed URL or any
// other scheme is always rejected, escape hatch or not. It guards the
// initial request, which a redirect policy never sees. label identifies
// the URL's role (e.g. "mithril aggregator URL") in the returned error.
func requireSecureURL(
	rawURL string,
	label string,
	allowInsecureHTTP bool,
) error {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf(
			"parsing %s %q: malformed URL",
			label,
			redactLocationURI(rawURL),
		)
	}
	if parsed.Hostname() == "" {
		return fmt.Errorf(
			"parsing %s %q: URL must include a host",
			label,
			redactLocationURI(rawURL),
		)
	}
	if parsed.User != nil {
		return fmt.Errorf(
			"parsing %s %q: URL must not include userinfo",
			label,
			redactLocationURI(rawURL),
		)
	}
	switch parsed.Scheme {
	case "https":
	case "http":
		if !allowInsecureHTTP {
			return fmt.Errorf(
				"%s %q must use https; set an explicit allow-insecure-http "+
					"option for local development or tests",
				label,
				redactLocationURI(rawURL),
			)
		}
	default:
		return fmt.Errorf(
			"%s %q must use https; set an explicit allow-insecure-http "+
				"option for local development or tests",
			label,
			redactLocationURI(rawURL),
		)
	}
	if !allowInsecureHTTP && isBlockedMithrilHost(parsed.Hostname()) {
		return fmt.Errorf("%s host %q is not allowed", label, parsed.Hostname())
	}
	if ip := net.ParseIP(parsed.Hostname()); ip != nil &&
		!allowInsecureHTTP && isBlockedMithrilIP(ip) {
		return fmt.Errorf("%s IP %s is not allowed", label, ip)
	}
	return nil
}

// ListMithrilStakeDistributions retrieves available Mithril stake
// distributions from the aggregator.
func (c *Client) ListMithrilStakeDistributions(
	ctx context.Context,
) ([]MithrilStakeDistributionListItem, error) {
	reqURL := c.aggregatorURL + "/artifact/mithril-stake-distributions"
	body, err := c.doGet(ctx, reqURL)
	if err != nil {
		return nil, fmt.Errorf(
			"listing Mithril stake distributions: %w",
			err,
		)
	}
	defer body.Close()

	var ret []MithrilStakeDistributionListItem
	if err := json.NewDecoder(body).Decode(&ret); err != nil {
		return nil, fmt.Errorf(
			"decoding Mithril stake distribution list: %w",
			err,
		)
	}
	return ret, nil
}

// GetMithrilStakeDistribution retrieves a Mithril stake distribution by hash.
func (c *Client) GetMithrilStakeDistribution(
	ctx context.Context,
	hash string,
) (*MithrilStakeDistribution, error) {
	reqURL := c.aggregatorURL + "/artifact/mithril-stake-distribution/" +
		url.PathEscape(hash)
	body, err := c.doGet(ctx, reqURL)
	if err != nil {
		return nil, fmt.Errorf(
			"getting Mithril stake distribution %s: %w",
			hash,
			err,
		)
	}
	defer body.Close()

	var ret MithrilStakeDistribution
	if err := json.NewDecoder(body).Decode(&ret); err != nil {
		return nil, fmt.Errorf(
			"decoding Mithril stake distribution %s: %w",
			hash,
			err,
		)
	}
	return &ret, nil
}

// ListCardanoStakeDistributions retrieves available Cardano stake
// distributions from the aggregator.
func (c *Client) ListCardanoStakeDistributions(
	ctx context.Context,
) ([]CardanoStakeDistributionListItem, error) {
	reqURL := c.aggregatorURL + "/artifact/cardano-stake-distributions"
	body, err := c.doGet(ctx, reqURL)
	if err != nil {
		return nil, fmt.Errorf(
			"listing Cardano stake distributions: %w",
			err,
		)
	}
	defer body.Close()

	var ret []CardanoStakeDistributionListItem
	if err := json.NewDecoder(body).Decode(&ret); err != nil {
		return nil, fmt.Errorf(
			"decoding Cardano stake distribution list: %w",
			err,
		)
	}
	return ret, nil
}

// GetCardanoStakeDistribution retrieves a Cardano stake distribution by hash
// or unique identifier.
func (c *Client) GetCardanoStakeDistribution(
	ctx context.Context,
	identifier string,
) (*CardanoStakeDistribution, error) {
	reqURL := c.aggregatorURL + "/artifact/cardano-stake-distribution/" +
		url.PathEscape(identifier)
	body, err := c.doGet(ctx, reqURL)
	if err != nil {
		return nil, fmt.Errorf(
			"getting Cardano stake distribution %s: %w",
			identifier,
			err,
		)
	}
	defer body.Close()

	var ret CardanoStakeDistribution
	if err := json.NewDecoder(body).Decode(&ret); err != nil {
		return nil, fmt.Errorf(
			"decoding Cardano stake distribution %s: %w",
			identifier,
			err,
		)
	}
	return &ret, nil
}

// getCertificateWithLimit fetches a certificate, failing once its body
// exceeds limit bytes, and returns the body size read. The limit is applied
// to the read itself, so an oversized body is never buffered or decoded.
func (c *Client) getCertificateWithLimit(
	ctx context.Context,
	hash string,
	limit int64,
) (*Certificate, int64, error) {
	reqURL := c.aggregatorURL + "/certificate/" + url.PathEscape(hash)
	body, err := c.doGet(ctx, reqURL)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"getting certificate %s: %w",
			hash,
			err,
		)
	}
	defer body.Close()

	// Reading one byte past the limit distinguishes overflow from a body
	// that ends exactly at it.
	data, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, 0, fmt.Errorf(
			"reading certificate %s: %w",
			hash,
			err,
		)
	}
	if int64(len(data)) > limit {
		return nil, 0, fmt.Errorf(
			"%w: certificate %s body exceeds %d bytes",
			errCertificateChainBudget,
			hash,
			limit,
		)
	}
	var cert Certificate
	if err := json.NewDecoder(bytes.NewReader(data)).Decode(&cert); err != nil {
		return nil, 0, fmt.Errorf(
			"decoding certificate %s: %w",
			hash,
			err,
		)
	}
	return &cert, int64(len(data)), nil
}

// doGet performs an HTTP GET request and returns the response body.
// The caller is responsible for closing the returned ReadCloser.
func (c *Client) doGet(
	ctx context.Context,
	reqURL string,
) (io.ReadCloser, error) {
	return c.doRequest(ctx, http.MethodGet, reqURL, nil, http.StatusOK)
}

// doRequest performs an HTTP request, treating only the listed statuses as
// success, and returns the response body. A non-nil payload is sent as JSON.
// The caller is responsible for closing the returned ReadCloser.
func (c *Client) doRequest(
	ctx context.Context,
	method string,
	reqURL string,
	payload []byte,
	okStatuses ...int,
) (io.ReadCloser, error) {
	if err := requireSecureURL(reqURL, "mithril aggregator URL", c.allowInsecureHTTP); err != nil {
		return nil, err
	}
	var reqBody io.Reader
	if payload != nil {
		reqBody = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, reqURL, reqBody)
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}
	httpuseragent.Set(req)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	httpClient, err := secureMithrilHTTPClient(
		c.httpClient,
		c.allowInsecureHTTP,
	)
	if err != nil {
		return nil, err
	}
	// Initial, redirect, and dial-time destinations are restricted above.
	resp, err := httpClient.Do( //nolint:gosec
		req,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"executing request: %w",
			redactLocationError(err, reqURL),
		)
	}
	if resp == nil || resp.Body == nil {
		return nil, errors.New("nil response from server")
	}

	if !slices.Contains(okStatuses, resp.StatusCode) {
		defer resp.Body.Close()
		bodyBytes, _ := io.ReadAll(
			io.LimitReader(resp.Body, 1024),
		)
		return nil, redactLocationError(&HTTPStatusError{
			StatusCode: resp.StatusCode,
			Body:       EscapeText(string(bodyBytes)),
		}, reqURL)
	}

	return &limitedReadCloser{
		Reader: io.LimitReader(resp.Body, maxResponseBytes),
		Closer: resp.Body,
	}, nil
}

// HTTPStatusError is an aggregator response with a status the request does
// not accept.
type HTTPStatusError struct {
	StatusCode int
	// Body is the escaped start of the response body.
	Body string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("unexpected status %d: %s", e.StatusCode, e.Body)
}

// isAggregatorNotFound reports whether err is the aggregator answering 404:
// it no longer serves, or never served, what was asked for.
func isAggregatorNotFound(err error) bool {
	var statusErr *HTTPStatusError
	return errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusNotFound
}

func decodePrimaryEncodedBytes(data string) ([]byte, bool) {
	if decoded, err := decodeHexString(data); err == nil {
		return decoded, true
	}
	if decoded, err := base64.StdEncoding.DecodeString(data); err == nil {
		return decoded, true
	}
	if decoded, err := base64.RawStdEncoding.DecodeString(data); err == nil {
		return decoded, true
	}
	if decoded, err := base64.URLEncoding.DecodeString(data); err == nil {
		return decoded, true
	}
	if decoded, err := base64.RawURLEncoding.DecodeString(data); err == nil {
		return decoded, true
	}
	return nil, false
}

// maxResponseBytes limits JSON API responses to 10 MiB to prevent
// OOM from a malicious or misconfigured aggregator.
const maxResponseBytes = 10 << 20

// limitedReadCloser wraps a size-limited Reader with the
// underlying connection's Closer.
type limitedReadCloser struct {
	io.Reader
	io.Closer
}
