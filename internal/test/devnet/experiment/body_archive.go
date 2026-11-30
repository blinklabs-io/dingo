//go:build linux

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

package experiment

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"

	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
)

// BlockArtifact identifies an exact retained corpus block. It is independent
// body evidence, never evidence that a measured node served the block.
type BlockArtifact struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Hash   string `json:"hash"`
	Type   uint   `json:"type"`
}

// BodyArchive reads explicitly declared immutable corpus artifacts. Keeping
// paths instead of decoded blocks avoids retaining the corpus in controller RAM.
type BodyArchive struct{ entries map[string]BlockArtifact }

// ErrArchivedBodyAbsent means no retained artifact was declared for this hash.
var ErrArchivedBodyAbsent = errors.New(
	"body is absent from the declared corpus archive",
)

// OpenBodyArchive verifies every declared block before daemon startup.
func OpenBodyArchive(entries []BlockArtifact) (*BodyArchive, error) {
	a := &BodyArchive{entries: make(map[string]BlockArtifact, len(entries))}
	for _, entry := range entries {
		if !filepath.IsAbs(entry.Path) || !fullHash(entry.Hash) ||
			!fullHash(entry.SHA256) ||
			a.entries[entry.Hash].Path != "" {
			return nil, errors.New(
				"invalid or duplicate retained body identity",
			)
		}
		if _, err := readBlockArtifact(entry); err != nil {
			return nil, err
		}
		a.entries[entry.Hash] = entry
	}
	return a, nil
}

// Read rechecks the bytes at use time, including the block decoder's body-hash
// validation. A changed file cannot inherit its startup attestation.
func (a *BodyArchive) Read(hash string) (common.Block, BlockArtifact, error) {
	if a == nil {
		return nil, BlockArtifact{}, ErrArchivedBodyAbsent
	}
	entry, ok := a.entries[hash]
	if !ok {
		return nil, BlockArtifact{}, ErrArchivedBodyAbsent
	}
	block, err := readBlockArtifact(entry)
	return block, entry, err
}

func readBlockArtifact(entry BlockArtifact) (common.Block, error) {
	raw, err := os.ReadFile(entry.Path)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != entry.SHA256 {
		return nil, errors.New("retained corpus body digest mismatch")
	}
	block, err := ledger.NewBlockFromCbor(entry.Type, raw)
	if err != nil {
		return nil, err
	}
	if block.Hash().String() != entry.Hash {
		return nil, errors.New(
			"retained corpus block differs from its declared full hash",
		)
	}
	return block, nil
}
