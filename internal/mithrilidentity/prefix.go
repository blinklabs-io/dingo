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

// Package mithrilidentity defines the dependency-free persisted identity of a
// certified Mithril immutable prefix.
package mithrilidentity

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

const BackendV2 = "v2"

// Artifact identifies the exact aggregator artifact that certified a prefix.
type Artifact struct {
	Backend         string `json:"backend"`
	Network         string `json:"network"`
	Digest          string `json:"digest"`
	Epoch           uint64 `json:"epoch"`
	LastImmutable   uint64 `json:"last_immutable"`
	CertificateHash string `json:"certificate_hash"`
}

// Point is a JSON-stable full chain point. Hash is lowercase hexadecimal.
type Point struct {
	Slot uint64 `json:"slot"`
	Hash string `json:"hash"`
}

// Prefix is the compact, byte-independent identity of one certified immutable
// prefix. It names the authenticated artifact and digest-list root, the exact
// closed prefix boundary and the full terminal point derived from the verified
// boundary trio.
type Prefix struct {
	Artifact      Artifact `json:"artifact"`
	MerkleRoot    string   `json:"merkle_root"`
	LastImmutable uint64   `json:"last_immutable"`
	Tip           Point    `json:"tip"`
}

// Validate rejects an incomplete or internally inconsistent prefix identity.
func (i Prefix) Validate() error {
	if i.Artifact.Backend != BackendV2 ||
		strings.TrimSpace(i.Artifact.Network) == "" {
		return errors.New("certified immutable prefix has an invalid artifact source")
	}
	for _, field := range []struct {
		name   string
		digest string
	}{
		{name: "artifact digest", digest: i.Artifact.Digest},
		{name: "certificate hash", digest: i.Artifact.CertificateHash},
		{name: "digest-list root", digest: i.MerkleRoot},
		{name: "terminal hash", digest: i.Tip.Hash},
	} {
		if err := validateSHA256Digest(field.digest); err != nil {
			return fmt.Errorf("certified immutable prefix %s: %w", field.name, err)
		}
	}
	if i.Artifact.LastImmutable < i.LastImmutable {
		return errors.New("certified immutable prefix exceeds its artifact beacon")
	}
	var epoch [8]byte
	binary.BigEndian.PutUint64(epoch[:], i.Artifact.Epoch)
	hasher := sha256.New()
	_, _ = hasher.Write(epoch[:])
	_, _ = hasher.Write([]byte(i.MerkleRoot))
	if hex.EncodeToString(hasher.Sum(nil)) != i.Artifact.Digest {
		return errors.New("certified immutable prefix artifact hash is inconsistent")
	}
	if i.Tip.Slot == 0 {
		return errors.New("certified immutable prefix terminal point is origin")
	}
	return nil
}

func validateSHA256Digest(digest string) error {
	decoded, err := hex.DecodeString(digest)
	if err != nil {
		return err
	}
	if len(decoded) != sha256.Size || digest != strings.ToLower(digest) {
		return errors.New("expected 64 lowercase hexadecimal characters")
	}
	return nil
}

// UnmarshalJSON requires every identity field and rejects extensions. The
// explicit pointers preserve presence for valid zero upper boundaries.
func (i *Prefix) UnmarshalJSON(data []byte) error {
	type artifactJSON struct {
		Backend         *string `json:"backend"`
		Network         *string `json:"network"`
		Digest          *string `json:"digest"`
		Epoch           *uint64 `json:"epoch"`
		LastImmutable   *uint64 `json:"last_immutable"`
		CertificateHash *string `json:"certificate_hash"`
	}
	type pointJSON struct {
		Slot *uint64 `json:"slot"`
		Hash *string `json:"hash"`
	}
	var raw struct {
		Artifact      *artifactJSON `json:"artifact"`
		MerkleRoot    *string       `json:"merkle_root"`
		LastImmutable *uint64       `json:"last_immutable"`
		Tip           *pointJSON    `json:"tip"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("certified immutable prefix identity has trailing data")
	}
	if raw.Artifact == nil || raw.MerkleRoot == nil ||
		raw.LastImmutable == nil || raw.Tip == nil ||
		raw.Artifact.Backend == nil || raw.Artifact.Network == nil ||
		raw.Artifact.Digest == nil || raw.Artifact.Epoch == nil ||
		raw.Artifact.LastImmutable == nil ||
		raw.Artifact.CertificateHash == nil ||
		raw.Tip.Slot == nil || raw.Tip.Hash == nil {
		return errors.New("certified immutable prefix identity is incomplete")
	}
	*i = Prefix{
		Artifact: Artifact{
			Backend:         *raw.Artifact.Backend,
			Network:         *raw.Artifact.Network,
			Digest:          *raw.Artifact.Digest,
			Epoch:           *raw.Artifact.Epoch,
			LastImmutable:   *raw.Artifact.LastImmutable,
			CertificateHash: *raw.Artifact.CertificateHash,
		},
		MerkleRoot:    *raw.MerkleRoot,
		LastImmutable: *raw.LastImmutable,
		Tip: Point{
			Slot: *raw.Tip.Slot,
			Hash: *raw.Tip.Hash,
		},
	}
	return i.Validate()
}
