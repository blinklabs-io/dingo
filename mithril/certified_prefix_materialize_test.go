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
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func resolvedFixturePrefix(
	t *testing.T,
	fixture *v2Fixture,
	last uint64,
) (BootstrapConfig, *CertifiedImmutablePrefix) {
	t.Helper()
	cfg := fixture.bootstrapConfig(t.TempDir())
	cfg.Logger = slog.New(slog.DiscardHandler)
	cfg.PinnedDigest = fixture.artifact.Hash
	prefix, err := ResolveCertifiedImmutablePrefix(t.Context(), cfg, last)
	require.NoError(t, err)
	fixture.immutableMu.Lock()
	fixture.immutableRequests = nil
	fixture.immutableMu.Unlock()
	fixture.immutableHits.Store(0)
	return cfg, prefix
}

func materializedRequestNumbers(fixture *v2Fixture) []uint64 {
	fixture.immutableMu.Lock()
	defer fixture.immutableMu.Unlock()
	return slices.Clone(fixture.immutableRequests)
}

func assertNoOpenPathHandles(t *testing.T, parent string) {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if os.IsNotExist(err) {
		// Windows makes directory removal itself prove that nested handles were
		// closed. Systems without procfs have no portable handle enumeration.
		return
	}
	require.NoError(t, err)
	prefix := filepath.Clean(parent) + string(os.PathSeparator)
	var leaked []string
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil {
			continue
		}
		target = filepath.Clean(strings.TrimSuffix(target, " (deleted)"))
		if strings.HasPrefix(target, prefix) {
			leaked = append(leaked, target)
		}
	}
	assert.Empty(t, leaked, "setup failure retained directory handles")
}

func TestMaterializeCertifiedImmutablePrefixPinsAndBoundsDownload(
	t *testing.T,
) {
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 3,
		validAllImmutables:  true,
	})
	cfg, prefix := resolvedFixturePrefix(t, fixture, 1)
	cfg.DownloadDir = filepath.Join(t.TempDir(), "new-download-parent")
	newer := fixture.publishNewerArtifact(t)
	slices.Reverse(fixture.listItems)
	require.NotEqual(t, prefix.Artifact.Digest, newer.Hash)

	materialized, err := MaterializeCertifiedImmutablePrefix(
		t.Context(), cfg, prefix,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, materialized.Close()) })

	db, err := materialized.ImmutableDB()
	require.NoError(t, err)
	tip, err := db.GetTip()
	require.NoError(t, err)
	assert.Equal(t, prefix.Tip, *tip)
	assert.ElementsMatch(t, []uint64{0, 1}, materializedRequestNumbers(fixture))
	assert.NotContains(
		t,
		fixture.requestedPaths(),
		"/artifact/cardano-database",
	)
	assert.Equal(t, int32(2), fixture.immutableHits.Load())
}

func TestMaterializeCertifiedImmutablePrefixRefusesContractDrift(t *testing.T) {
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 1,
		validAllImmutables:  true,
	})
	cfg, prefix := resolvedFixturePrefix(t, fixture, 1)

	tests := map[string]func(*BootstrapConfig, *CertifiedImmutablePrefix){
		"config pin": func(cfg *BootstrapConfig, _ *CertifiedImmutablePrefix) {
			cfg.PinnedDigest = strings.Repeat("a", 64)
		},
		"config pin whitespace": func(cfg *BootstrapConfig, _ *CertifiedImmutablePrefix) {
			cfg.PinnedDigest = " " + cfg.PinnedDigest
		},
		"backend": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Artifact.Backend = "other"
		},
		"artifact digest": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Artifact.Digest = strings.Repeat("a", 64)
		},
		"network": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Artifact.Network = "mainnet"
		},
		"beacon epoch": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Artifact.Beacon.Epoch++
		},
		"beacon immutable": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Artifact.Beacon.ImmutableFileNumber++
		},
		"certificate": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Artifact.CertificateHash = strings.Repeat("b", 64)
		},
		"root": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.MerkleRoot = strings.Repeat("c", 64)
		},
		"missing digest": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			delete(p.Digests, "00000.chunk")
		},
		"extra digest": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Digests["00002.chunk"] = strings.Repeat("d", 64)
		},
		"altered digest": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Digests["00000.chunk"] = strings.Repeat("d", 64)
		},
		"tip": func(_ *BootstrapConfig, p *CertifiedImmutablePrefix) {
			p.Tip = ocommon.NewPoint(p.Tip.Slot+1, p.Tip.Hash)
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			localCfg := cfg
			localCfg.DownloadDir = t.TempDir()
			localPrefix := *prefix
			localPrefix.Digests = maps.Clone(prefix.Digests)
			mutate(&localCfg, &localPrefix)
			materialized, err := MaterializeCertifiedImmutablePrefix(
				t.Context(), localCfg, &localPrefix,
			)
			require.Error(t, err)
			assert.Nil(t, materialized)
		})
	}
}

func TestMaterializeCertifiedImmutablePrefixReverifiesDigestRoot(t *testing.T) {
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 1,
		validAllImmutables:  true,
	})
	cfg, prefix := resolvedFixturePrefix(t, fixture, 0)
	fixture.digestEntries[0].Digest = strings.Repeat("0", 64)
	digestJSON, marshalErr := json.Marshal(fixture.digestEntries)
	require.NoError(t, marshalErr)
	fixture.digestArchive = buildTarZst(t, map[string][]byte{
		"preprod.digests.json": digestJSON,
	})
	materialized, err := MaterializeCertifiedImmutablePrefix(
		t.Context(), cfg, prefix,
	)
	require.ErrorContains(t, err, "digest merkle root mismatch")
	assert.Nil(t, materialized)
}

func TestMaterializeCertifiedImmutablePrefixRefusesBoundaryTamper(
	t *testing.T,
) {
	boundary := uint64(1)
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 1,
		validAllImmutables:  true,
	})
	cfg, prefix := resolvedFixturePrefix(t, fixture, boundary)
	fixture.immutableArchives[boundary] = buildTarZst(t, map[string][]byte{
		"immutable/00001.chunk":     []byte("changed"),
		"immutable/00001.primary":   fixture.immutableContent["00001.primary"],
		"immutable/00001.secondary": fixture.immutableContent["00001.secondary"],
	})
	materialized, err := MaterializeCertifiedImmutablePrefix(
		t.Context(), cfg, prefix,
	)
	require.Error(t, err)
	assert.Nil(t, materialized)
}

func TestMaterializedCertifiedImmutablePrefixSmallerView(t *testing.T) {
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 2,
		validAllImmutables:  true,
	})
	cfg, full := resolvedFixturePrefix(t, fixture, 2)
	_, smaller := resolvedFixturePrefix(t, fixture, 0)
	materialized, err := MaterializeCertifiedImmutablePrefix(
		t.Context(), cfg, full,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, materialized.Close()) })

	view, err := materialized.ImmutableDBView(smaller)
	require.NoError(t, err)
	tip, err := view.GetTip()
	require.NoError(t, err)
	assert.Equal(t, smaller.Tip, *tip)

	for name, mutate := range map[string]func(*CertifiedImmutablePrefix){
		"identity": func(p *CertifiedImmutablePrefix) { p.Artifact.Beacon.Epoch++ },
		"subset": func(p *CertifiedImmutablePrefix) {
			p.Digests["00000.chunk"] = strings.Repeat("a", 64)
		},
		"tip":    func(p *CertifiedImmutablePrefix) { p.Tip.Slot++ },
		"larger": func(p *CertifiedImmutablePrefix) { p.LastImmutable = 3 },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := *smaller
			candidate.Digests = maps.Clone(smaller.Digests)
			mutate(&candidate)
			view, err := materialized.ImmutableDBView(&candidate)
			require.Error(t, err)
			assert.Nil(t, view)
		})
	}
}

func TestMaterializeCertifiedImmutablePrefixCleansFailureAndCancellation(
	t *testing.T,
) {
	for _, cancel := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancel), func(t *testing.T) {
			boundary := uint64(0)
			fixture := newV2Fixture(t, v2FixtureOptions{
				immutableFileNumber: 0,
				validAllImmutables:  true,
			})
			cfg, prefix := resolvedFixturePrefix(t, fixture, 0)
			parent := t.TempDir()
			cfg.DownloadDir = parent
			ctx, cancelFunc := context.WithCancel(t.Context())
			if cancel {
				fixture.immutableGate = cancelFunc
			} else {
				fixture.immutableArchives[boundary] = []byte("not an archive")
			}
			materialized, err := MaterializeCertifiedImmutablePrefix(
				ctx, cfg, prefix,
			)
			cancelFunc()
			require.Error(t, err)
			assert.Nil(t, materialized)
			entries, readErr := os.ReadDir(parent)
			require.NoError(t, readErr)
			assert.Empty(t, entries)
		})
	}
}

func TestMaterializeCertifiedImmutablePrefixCleansSetupFailure(t *testing.T) {
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 1,
		validAllImmutables:  true,
	})
	cfg, prefix := resolvedFixturePrefix(t, fixture, 1)
	cfg.DownloadMaxBytes = math.MaxInt64
	cfg.DownloadDir = filepath.Join(t.TempDir(), "downloads")

	for range 2 {
		materialized, err := MaterializeCertifiedImmutablePrefix(
			t.Context(), cfg, prefix,
		)
		require.ErrorIs(t, err, errArtifactDownloadBudget)
		assert.Nil(t, materialized)
		entries, readErr := os.ReadDir(cfg.DownloadDir)
		require.NoError(t, readErr)
		assert.Empty(t, entries)
		assertNoOpenPathHandles(t, cfg.DownloadDir)
	}
}

func TestMaterializedCertifiedImmutablePrefixCloseIsIdempotent(t *testing.T) {
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 0,
		validAllImmutables:  true,
	})
	cfg, prefix := resolvedFixturePrefix(t, fixture, 0)
	materialized, err := MaterializeCertifiedImmutablePrefix(
		t.Context(), cfg, prefix,
	)
	require.NoError(t, err)
	require.NoError(t, materialized.Close())
	require.NoError(t, materialized.Close())
	db, err := materialized.ImmutableDB()
	assert.ErrorIs(t, err, ErrMaterializedCertifiedPrefixClosed)
	assert.Nil(t, db)
}

func TestMaterializedCertifiedImmutablePrefixCloseKeepsPathSubstitute(
	t *testing.T,
) {
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: 0,
		validAllImmutables:  true,
	})
	cfg, prefix := resolvedFixturePrefix(t, fixture, 0)
	materialized, err := MaterializeCertifiedImmutablePrefix(
		t.Context(), cfg, prefix,
	)
	require.NoError(t, err)

	original := materialized.owned.path
	moved := original + "-moved"
	require.NoError(t, os.Rename(original, moved))
	require.NoError(t, os.Mkdir(original, 0o700))
	marker := filepath.Join(original, "keep")
	require.NoError(t, os.WriteFile(marker, []byte("keep"), 0o600))

	err = materialized.Close()
	require.ErrorIs(t, err, errBootstrapCleanupIdentity)
	assert.FileExists(t, marker)
}

func TestMaterializeCertifiedImmutablePrefixRequiresPrefix(t *testing.T) {
	materialized, err := MaterializeCertifiedImmutablePrefix(
		t.Context(), BootstrapConfig{}, nil,
	)
	require.ErrorContains(t, err, "certified immutable prefix")
	assert.Nil(t, materialized)
}

func TestMaterializedCertifiedImmutablePrefixViewRequiresPrefix(t *testing.T) {
	materialized := &MaterializedCertifiedImmutablePrefix{}
	view, err := materialized.ImmutableDBView(nil)
	require.ErrorContains(t, err, "certified immutable prefix")
	assert.Nil(t, view)
}

func TestMaterializedCertifiedImmutablePrefixCloseNil(t *testing.T) {
	var materialized *MaterializedCertifiedImmutablePrefix
	require.NoError(t, materialized.Close())
}
