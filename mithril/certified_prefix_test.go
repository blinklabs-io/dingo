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
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func testPrefixDigestMap(last uint64) map[string]string {
	digests := make(map[string]string, (last+1)*3)
	for num := uint64(0); num <= last; num++ {
		for _, ext := range immutableFileExtensions {
			digests[fmt.Sprintf("%05d.%s", num, ext)] = testDigest
		}
	}
	return digests
}

func TestResolveCertifiedImmutablePrefixPinsArtifactAndBoundary(t *testing.T) {
	t.Parallel()

	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 2,
		validAllImmutables:  true,
	})
	pinned := fixture.artifact.Hash
	newer := fixture.publishNewerArtifact(t)
	slices.Reverse(fixture.listItems)
	require.NotEqual(t, pinned, newer.Hash)
	fixture.requestedPaths()

	cfg := fixture.bootstrapConfig(t.TempDir())
	cfg.Logger = slog.New(slog.DiscardHandler)
	cfg.PinnedDigest = pinned
	prefix, err := ResolveCertifiedImmutablePrefix(
		context.Background(), cfg, 2,
	)
	require.NoError(t, err)
	require.NotNil(t, prefix)

	assert.Equal(t, pinned, prefix.Artifact.Digest)
	assert.Equal(t, fixture.artifact.CertificateHash,
		prefix.Artifact.CertificateHash)
	assert.Equal(t, fixture.artifact.MerkleRoot, prefix.MerkleRoot)
	assert.Equal(t, uint64(2), prefix.LastImmutable)
	assert.Len(t, prefix.Digests, 9)
	assert.Equal(t, uint64(1020), prefix.Tip.Slot)
	secondary := fixture.immutableContent["00002.secondary"]
	require.GreaterOrEqual(t, len(secondary), 40)
	assert.Equal(t, secondary[len(secondary)-40:len(secondary)-8],
		prefix.Tip.Hash)
	assert.Contains(t, fixture.requestedPaths(),
		"/artifact/cardano-database/"+pinned)
	identity := prefix.Identity()
	assert.Equal(t, prefix.Artifact.Backend, identity.Artifact.Backend)
	assert.Equal(t, prefix.Artifact.Network, identity.Artifact.Network)
	assert.Equal(t, prefix.Artifact.Digest, identity.Artifact.Digest)
	assert.Equal(t, prefix.Artifact.Beacon.Epoch, identity.Artifact.Epoch)
	assert.Equal(t, prefix.Artifact.Beacon.ImmutableFileNumber,
		identity.Artifact.LastImmutable)
	assert.Equal(t, prefix.Artifact.CertificateHash,
		identity.Artifact.CertificateHash)
	assert.Equal(t, prefix.MerkleRoot, identity.MerkleRoot)
	assert.Equal(t, prefix.LastImmutable, identity.LastImmutable)
	assert.Equal(t, prefix.Tip.Slot, identity.Tip.Slot)
	assert.Equal(t, fmt.Sprintf("%x", prefix.Tip.Hash), identity.Tip.Hash)
}

func TestResolveCertifiedImmutablePrefixRequiresPin(t *testing.T) {
	t.Parallel()

	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 0,
		validAllImmutables:  true,
	})
	cfg := fixture.bootstrapConfig(t.TempDir())
	cfg.Logger = slog.New(slog.DiscardHandler)
	_, err := ResolveCertifiedImmutablePrefix(t.Context(), cfg, 0)
	require.ErrorContains(t, err, "pinned artifact digest")
	assert.Empty(t, fixture.requestedPaths())
}

func TestResolveCertifiedImmutablePrefixVerifiesFullDigestRoot(t *testing.T) {
	t.Parallel()

	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 1,
		validAllImmutables:  true,
		tamperDigestList:    true,
	})
	cfg := fixture.bootstrapConfig(t.TempDir())
	cfg.Logger = slog.New(slog.DiscardHandler)
	cfg.PinnedDigest = fixture.artifact.Hash
	_, err := ResolveCertifiedImmutablePrefix(t.Context(), cfg, 0)
	require.ErrorContains(t, err, "digest merkle root mismatch")
}

func TestResolveCertifiedImmutablePrefixVerifiesBoundaryDigest(t *testing.T) {
	t.Parallel()

	boundary := uint64(1)
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 1,
		validAllImmutables:  true,
		tamperImmutable:     &boundary,
	})
	cfg := fixture.bootstrapConfig(t.TempDir())
	cfg.Logger = slog.New(slog.DiscardHandler)
	cfg.PinnedDigest = fixture.artifact.Hash
	_, err := ResolveCertifiedImmutablePrefix(t.Context(), cfg, boundary)
	require.Error(t, err)
	assert.ErrorContains(t, err, "digest")
}

func TestCertifiedPrefixDigestsRequiresExactClosedTrios(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		mutate  func(map[string]string)
		wantErr string
	}{
		{
			name: "missing member",
			mutate: func(digests map[string]string) {
				delete(digests, "00001.primary")
			},
			wantErr: "missing certified digest",
		},
		{
			name: "unexpected member",
			mutate: func(digests map[string]string) {
				digests["00001.other"] = testDigest
			},
			wantErr: "unexpected immutable file",
		},
		{
			name: "malformed digest",
			mutate: func(digests map[string]string) {
				digests["00001.primary"] = "not-a-sha256"
			},
			wantErr: "invalid SHA-256 digest",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			digests := testPrefixDigestMap(1)
			test.mutate(digests)
			_, err := certifiedPrefixDigests(digests, 1)
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestCertifiedPrefixDigestsHasExactMainnetPrefixShape(t *testing.T) {
	t.Parallel()

	digests := testPrefixDigestMap(1801)
	prefix, err := certifiedPrefixDigests(digests, 1800)
	require.NoError(t, err)
	assert.Len(t, prefix, 5403)
	assert.Contains(t, prefix, "00000.chunk")
	assert.Contains(t, prefix, "01800.secondary")
	assert.NotContains(t, prefix, "01801.chunk")
}

func TestDigestMapRejectsDuplicateCertifiedName(t *testing.T) {
	t.Parallel()

	entries := []CardanoDatabaseDigestEntry{
		{ImmutableFileName: "00000.chunk", Digest: testDigest},
		{ImmutableFileName: "00000.chunk", Digest: strings.Repeat("0", 64)},
	}
	_, err := digestMapForArtifact(entries, 0)
	require.ErrorContains(t, err, "duplicate immutable file")
}
