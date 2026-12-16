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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strings"

	"github.com/blinklabs-io/dingo/keystore"
	"github.com/blinklabs-io/gouroboros/cbor"
	bls12381 "github.com/consensys/gnark-crypto/ecc/bls12-381"
	"github.com/consensys/gnark-crypto/ecc/bls12-381/fr"
)

// ErrInvalidSigningKey is returned when a vote signing key scalar is
// malformed, zero, or not below the BLS12-381 scalar field modulus.
var ErrInvalidSigningKey = errors.New("invalid vote signing key")

// ErrInvalidPublicKey is returned when a voter public key is malformed,
// not on the curve/subgroup, or the point at infinity.
var ErrInvalidPublicKey = errors.New("invalid voter public key")

const voteSigningKeySize = 32

// voteSigningKeysFileMaxSize bounds a key bundle file: a Cardano text
// envelope is under 200 bytes, so this holds several thousand keys.
const voteSigningKeysFileMaxSize = 1 << 20

// voterPoolKeyHashSize is the Blake2b-224 pool key hash length.
const voterPoolKeyHashSize = 28

// VoteSigningKey is a BLS12-381 MinSig signing key for Leios votes: a
// scalar secret key with its G2 public key.
type VoteSigningKey struct {
	sk  *big.Int
	pub bls12381.G2Affine
	// pq is set instead of sk and pub for a post-quantum key.
	pq *pqVoteKey
}

// PublicKey returns the G2 public key for this signing key.
func (k *VoteSigningKey) PublicKey() *bls12381.G2Affine {
	return &k.pub
}

// PublicKeyBytes returns the 96-byte compressed G2 public key, or for a
// post-quantum key its CIP-0206 public key object.
func (k *VoteSigningKey) PublicKeyBytes() []byte {
	if k.pq != nil {
		return k.pq.pub
	}
	pubBytes := k.pub.Bytes()
	return pubBytes[:]
}

// ParseVoteSigningKey parses a hex-encoded 32-byte big-endian scalar.
// Scalars of zero or at least the scalar field modulus are rejected (no
// silent reduction).
func ParseVoteSigningKey(hexStr string) (*VoteSigningKey, error) {
	raw, err := hex.DecodeString(hexStr)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSigningKey, err)
	}
	if len(raw) != voteSigningKeySize {
		return nil, fmt.Errorf(
			"%w: must be %d bytes, got %d",
			ErrInvalidSigningKey,
			voteSigningKeySize,
			len(raw),
		)
	}
	sk := new(big.Int).SetBytes(raw)
	if sk.Sign() == 0 || sk.Cmp(fr.Modulus()) >= 0 {
		return nil, fmt.Errorf(
			"%w: scalar must be in [1, r)",
			ErrInvalidSigningKey,
		)
	}
	key := &VoteSigningKey{sk: sk}
	key.pub.ScalarMultiplicationBase(sk)
	return key, nil
}

// LoadVoteSigningKeysFile reads the Leios BLS signing keys of a block
// producer. It accepts a raw hex scalar, a Cardano text envelope, or a JSON
// array of envelopes, like the reference node's --shelley-bls-key.
// A rotation pair keeps a pool voting across the epoch in which its
// registered key changes, and a bundle of many pools' keys votes for every
// seat they collectively hold. Keys are returned in file order. An empty
// array yields no keys, which leaves voting disabled. One invalid element
// fails the whole file.
//
// Each envelope carries the 32-byte big-endian signing scalar as CBOR in cborHex.
// The file must be accessible only by its owner and at most
// voteSigningKeysFileMaxSize bytes. The permission check and read use the same
// open file handle.
func LoadVoteSigningKeysFile(path string) ([]*VoteSigningKey, error) {
	data, err := readVoteSigningKeyFile(path, voteSigningKeysFileMaxSize)
	if err != nil {
		return nil, err
	}
	keys, err := parseVoteSigningKeysFile(data)
	if err != nil {
		return nil, fmt.Errorf("vote signing key file %q: %w", path, err)
	}
	return keys, nil
}

// readVoteSigningKeyFile reads a key file of at most limit bytes after the
// permission check on the open handle.
func readVoteSigningKeyFile(path string, limit int) ([]byte, error) {
	f, err := keystore.OpenRegularFile(path)
	if err != nil {
		return nil, fmt.Errorf("open vote signing key file: %w", err)
	}
	defer f.Close() //nolint:errcheck // read-only handle
	if err := keystore.CheckOpenFilePermissions(f); err != nil {
		return nil, err
	}
	// Read one byte past the limit so oversized files are rejected
	// rather than silently truncated.
	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return nil, fmt.Errorf("read vote signing key file: %w", err)
	}
	if len(data) > limit {
		return nil, fmt.Errorf(
			"vote signing key file %q exceeds %d bytes",
			path,
			limit,
		)
	}
	return data, nil
}

type voteSigningKeyEnvelope struct {
	Type    string `json:"type"`
	CborHex string `json:"cborHex"`
}

func parseVoteSigningKeyFile(data []byte) (*VoteSigningKey, error) {
	trimmed := strings.TrimSpace(string(data))
	if !strings.HasPrefix(trimmed, "{") {
		return ParseVoteSigningKey(trimmed)
	}

	var envelope voteSigningKeyEnvelope
	if err := json.Unmarshal([]byte(trimmed), &envelope); err != nil {
		return nil, fmt.Errorf("decode Cardano signing key envelope: %w", err)
	}
	return voteSigningKeyFromEnvelope(envelope)
}

// parseVoteSigningKeysFile parses a key file holding a JSON array of Cardano
// text envelopes, a single envelope, or the legacy raw hex scalar. Every
// array element must be an envelope: a bare hex string inside the array is
// rejected, and so is a null file, which is not an empty array.
func parseVoteSigningKeysFile(data []byte) ([]*VoteSigningKey, error) {
	trimmed := strings.TrimSpace(string(data))
	if !strings.HasPrefix(trimmed, "[") {
		key, err := parseVoteSigningKeyFile(data)
		if err != nil {
			return nil, err
		}
		return []*VoteSigningKey{key}, nil
	}

	var envelopes []voteSigningKeyEnvelope
	if err := json.Unmarshal([]byte(trimmed), &envelopes); err != nil {
		return nil, fmt.Errorf(
			"decode Cardano signing key envelope array: %w",
			err,
		)
	}
	keys := make([]*VoteSigningKey, 0, len(envelopes))
	for i, envelope := range envelopes {
		key, err := voteSigningKeyFromEnvelope(envelope)
		if err != nil {
			return nil, fmt.Errorf("key %d: %w", i, err)
		}
		keys = append(keys, key)
	}
	return keys, nil
}

func voteSigningKeyFromEnvelope(
	envelope voteSigningKeyEnvelope,
) (*VoteSigningKey, error) {
	keyType := strings.ToLower(envelope.Type)
	if strings.Contains(keyType, "fn-dsa") {
		return pqVoteSigningKeyFromEnvelope(envelope)
	}
	if !strings.Contains(keyType, "bls") &&
		!strings.Contains(keyType, "leios") {
		return nil, fmt.Errorf(
			"%w: unsupported Cardano signing key type %q",
			ErrInvalidSigningKey,
			envelope.Type,
		)
	}
	cborBytes, err := hex.DecodeString(envelope.CborHex)
	if err != nil {
		return nil, fmt.Errorf("decode Cardano signing key cborHex: %w", err)
	}
	var scalar []byte
	read, err := cbor.Decode(cborBytes, &scalar)
	if err != nil {
		return nil, fmt.Errorf("decode Cardano signing key cborHex: %w", err)
	}
	if read != len(cborBytes) {
		return nil, fmt.Errorf(
			"%w: trailing bytes after Cardano signing key CBOR value",
			ErrInvalidSigningKey,
		)
	}
	return ParseVoteSigningKey(hex.EncodeToString(scalar))
}

// ParseVoterPublicKey parses a hex-encoded 96-byte compressed G2 public
// key, rejecting points not in the subgroup and the point at infinity.
func ParseVoterPublicKey(hexStr string) (*bls12381.G2Affine, error) {
	raw, err := hex.DecodeString(hexStr)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPublicKey, err)
	}
	if len(raw) != VotePublicKeySize {
		return nil, fmt.Errorf(
			"%w: must be %d bytes, got %d",
			ErrInvalidPublicKey,
			VotePublicKeySize,
			len(raw),
		)
	}
	var point bls12381.G2Affine
	// SetBytes validates curve membership and subgroup order.
	if _, err := point.SetBytes(raw); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPublicKey, err)
	}
	if point.IsInfinity() {
		return nil, fmt.Errorf(
			"%w: point is infinity",
			ErrInvalidPublicKey,
		)
	}
	return &point, nil
}

// pqVoteSigningKeyFromEnvelope reads a post-quantum vote key: the 32-byte
// seed as CBOR in cborHex, under a type naming FN-DSA.
func pqVoteSigningKeyFromEnvelope(
	envelope voteSigningKeyEnvelope,
) (*VoteSigningKey, error) {
	cborBytes, err := hex.DecodeString(envelope.CborHex)
	if err != nil {
		return nil, fmt.Errorf("decode Cardano signing key cborHex: %w", err)
	}
	var seed []byte
	read, err := cbor.Decode(cborBytes, &seed)
	if err != nil {
		return nil, fmt.Errorf("decode Cardano signing key cborHex: %w", err)
	}
	if read != len(cborBytes) {
		return nil, fmt.Errorf(
			"%w: trailing bytes after Cardano signing key CBOR value",
			ErrInvalidSigningKey,
		)
	}
	return NewPQVoteSigningKey(seed)
}
