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
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"strings"

	"github.com/blinklabs-io/dingo/internal/mithrilidentity"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// CertifiedImmutablePrefix identifies one exact, closed prefix of a pinned
// Cardano database artifact. Digests contains precisely the chunk, primary and
// secondary files numbered zero through LastImmutable. Tip is the last block
// read from the digest-verified boundary trio.
type CertifiedImmutablePrefix struct {
	Artifact      SelectedArtifact
	MerkleRoot    string
	LastImmutable uint64
	Tip           ocommon.Point
	Digests       map[string]string
}

// CertifiedImmutablePoint is the dependency-free, JSON-stable full point used
// by CertifiedImmutablePrefixIdentity.
type CertifiedImmutablePoint = mithrilidentity.Point

// CertifiedImmutablePrefixIdentity is the dependency-free persisted contract
// produced by CertifiedImmutablePrefix.Identity.
type CertifiedImmutablePrefixIdentity = mithrilidentity.Prefix

// Identity returns the stable identity of the resolved certified prefix.
func (p *CertifiedImmutablePrefix) Identity() CertifiedImmutablePrefixIdentity {
	if p == nil {
		return CertifiedImmutablePrefixIdentity{}
	}
	return CertifiedImmutablePrefixIdentity{
		Artifact: mithrilidentity.Artifact{
			Backend:         p.Artifact.Backend,
			Network:         p.Artifact.Network,
			Digest:          p.Artifact.Digest,
			Epoch:           p.Artifact.Beacon.Epoch,
			LastImmutable:   p.Artifact.Beacon.ImmutableFileNumber,
			CertificateHash: p.Artifact.CertificateHash,
		},
		MerkleRoot:    p.MerkleRoot,
		LastImmutable: p.LastImmutable,
		Tip: CertifiedImmutablePoint{
			Slot: p.Tip.Slot,
			Hash: hex.EncodeToString(p.Tip.Hash),
		},
	}
}

// ResolveCertifiedImmutablePrefix authenticates cfg.PinnedDigest and returns
// an exact immutable prefix through lastImmutable. It verifies the artifact's
// certificate chain and its complete digest-list merkle root before filtering
// the manifest, then downloads only the boundary trio to derive its terminal
// point through a digest-verified ImmutableDB.
//
// The pin is required: a caller preparing a reproducible experiment must name
// the artifact rather than allowing the aggregator's latest pointer to move.
// ctx owns artifact resolution, verification and the boundary download. All
// files and handles opened here are closed before the call returns.
func ResolveCertifiedImmutablePrefix(
	ctx context.Context,
	cfg BootstrapConfig,
	lastImmutable uint64,
) (retPrefix *CertifiedImmutablePrefix, retErr error) {
	pinned := cfg.PinnedDigest
	if strings.TrimSpace(pinned) == "" {
		return nil, errors.New(
			"certified immutable prefix requires a pinned artifact digest",
		)
	}

	bcfg, url, err := prepareFeedConfig(cfg)
	if err != nil {
		return nil, err
	}
	// A normal feed deliberately follows the latest artifact. This resolver is
	// the explicit pinned path, so restore the required pin after applying the
	// shared feed validation and defaults.
	bcfg.PinnedDigest = pinned
	client := newMithrilClient(url, bcfg.AllowInsecureHTTP)
	artifact, err := selectVerifiedArtifact(ctx, bcfg, client)
	if err != nil {
		return nil, err
	}
	if lastImmutable > artifact.Beacon.ImmutableFileNumber {
		return nil, fmt.Errorf(
			"immutable prefix boundary %05d exceeds pinned artifact target %05d",
			lastImmutable, artifact.Beacon.ImmutableFileNumber,
		)
	}
	if bcfg.DownloadDir != "" {
		if err := os.MkdirAll(bcfg.DownloadDir, extractDirMode); err != nil {
			return nil, fmt.Errorf(
				"creating certified prefix download directory: %w", err,
			)
		}
	}
	downloadRoot, owned, err := createBootstrapDir(
		bcfg.DownloadDir,
		"dingo-mithril-certified-prefix-"+truncateDigest(artifact.Hash)+"-*",
	)
	if err != nil {
		return nil, fmt.Errorf("creating certified prefix directory: %w", err)
	}
	defer func() {
		if cleanupErr := owned.cleanup(); cleanupErr != nil {
			retPrefix = nil
			retErr = errors.Join(retErr, cleanupErr)
		}
	}()
	bcfg.DownloadDir = downloadRoot
	dcfg, closeDigestClient, err := withOneShotDownloadClient(
		bcfg, url, downloadRoot, false,
	)
	if err != nil {
		return nil, err
	}
	digests, err := fetchVerifiedDigests(
		ctx, client, dcfg, artifact, downloadRoot,
	)
	closeDigestClient()
	if err != nil {
		return nil, err
	}

	feedCfg := ChunkFeedConfig{
		Bootstrap:      bcfg,
		StartImmutable: lastImmutable,
		WindowChunks:   1,
		Workers:        1,
		RawBlocks:      true,
	}
	feed, err := newVerifiedChunkFeed(
		ctx, feedCfg, bcfg, client, artifact, digests,
	)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := feed.Close(); closeErr != nil {
			retPrefix = nil
			retErr = errors.Join(retErr, closeErr)
		}
	}()

	prefixDigests, err := certifiedPrefixDigests(
		digests, lastImmutable,
	)
	if err != nil {
		return nil, err
	}
	boundary, err := feed.Next(ctx)
	if err != nil {
		return nil, fmt.Errorf(
			"reading certified immutable boundary %05d: %w",
			lastImmutable, err,
		)
	}
	if len(boundary.Raw) == 0 {
		return nil, fmt.Errorf(
			"certified immutable boundary %05d contains no blocks",
			lastImmutable,
		)
	}
	last := boundary.Raw[len(boundary.Raw)-1]
	return &CertifiedImmutablePrefix{
		Artifact: SelectedArtifact{
			Backend:         BackendV2,
			Network:         artifact.Network,
			Digest:          artifact.Hash,
			Beacon:          artifact.Beacon,
			CertificateHash: artifact.CertificateHash,
		},
		MerkleRoot:    artifact.MerkleRoot,
		LastImmutable: lastImmutable,
		Tip: ocommon.NewPoint(
			last.Slot, append([]byte(nil), last.Hash...),
		),
		Digests: maps.Clone(prefixDigests),
	}, nil
}

// certifiedPrefixDigests filters an authenticated artifact manifest to one
// exact closed prefix. Every number in the prefix must have exactly the three
// files an ImmutableDB chunk requires; no other file for those numbers is
// admitted.
func certifiedPrefixDigests(
	digests map[string]string,
	lastImmutable uint64,
) (map[string]string, error) {
	prefix := make(map[string]string)
	for name, digest := range digests {
		num, ok := immutableFileNumberFromName(name)
		if !ok || num > lastImmutable {
			continue
		}
		expected := false
		for _, ext := range immutableFileExtensions {
			if name == fmt.Sprintf("%05d.%s", num, ext) {
				expected = true
				break
			}
		}
		if !expected {
			return nil, fmt.Errorf(
				"unexpected immutable file %q in certified prefix", name,
			)
		}
		if err := validateSHA256Digest(digest); err != nil {
			return nil, fmt.Errorf(
				"invalid SHA-256 digest for %s: %w", name, err,
			)
		}
		prefix[name] = digest
	}
	for num := uint64(0); ; num++ {
		for _, ext := range immutableFileExtensions {
			name := fmt.Sprintf("%05d.%s", num, ext)
			if _, ok := prefix[name]; !ok {
				return nil, fmt.Errorf(
					"missing certified digest for immutable file %s", name,
				)
			}
		}
		if num == lastImmutable {
			break
		}
	}
	return prefix, nil
}

func validateSHA256Digest(digest string) error {
	decoded, err := hex.DecodeString(digest)
	if err != nil {
		return err
	}
	if len(decoded) != 32 || digest != strings.ToLower(digest) {
		return errors.New("expected 64 lowercase hexadecimal characters")
	}
	return nil
}
