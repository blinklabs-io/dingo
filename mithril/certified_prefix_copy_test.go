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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func materializedCopyFixture(
	t *testing.T,
	last uint64,
) (*MaterializedCertifiedImmutablePrefix, *CertifiedImmutablePrefix) {
	t.Helper()
	fixture := newV2Fixture(t, v2FixtureOptions{
		immutableFileNumber: last,
		validAllImmutables:  true,
	})
	cfg, prefix := resolvedFixturePrefix(t, fixture, last)
	materialized, err := MaterializeCertifiedImmutablePrefix(
		t.Context(), cfg, prefix,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, materialized.Close()) })
	return materialized, prefix
}

func assertCopiedPrefix(
	t *testing.T,
	destination string,
	prefix *CertifiedImmutablePrefix,
) {
	t.Helper()
	immutableDir := filepath.Join(destination, "immutable")
	entries, err := os.ReadDir(immutableDir)
	require.NoError(t, err)
	require.Len(t, entries, len(prefix.Digests))
	for _, entry := range entries {
		digest, ok := prefix.Digests[entry.Name()]
		require.True(t, ok, "unexpected copied file %s", entry.Name())
		require.True(t, entry.Type().IsRegular())
		file, err := os.Open(filepath.Join(immutableDir, entry.Name()))
		require.NoError(t, err)
		observed, _, hashErr := sha256Reader(file, entry.Name())
		closeErr := file.Close()
		require.NoError(t, errors.Join(hashErr, closeErr))
		assert.Equal(t, digest, observed, entry.Name())
	}
}

func requireHardLink(t *testing.T, oldname, newname string) {
	t.Helper()
	if err := os.Link(oldname, newname); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
}

func findCopyStagingDir(t *testing.T, parent string) string {
	t.Helper()
	entries, err := os.ReadDir(parent)
	require.NoError(t, err)
	for _, entry := range entries {
		if entry.IsDir() && strings.HasPrefix(entry.Name(), ".extract-") {
			return filepath.Join(parent, entry.Name())
		}
	}
	t.Fatal("copy staging directory not found")
	return ""
}

func TestCopyVerifiedPrefixCopiesExactSmallerView(t *testing.T) {
	t.Parallel()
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

	// An unrelated file in the retained source is not part of the certified
	// view and must never become part of the exported ChainDB.
	require.NoError(
		t,
		materialized.root.WriteFile("not-certified", []byte("x"), 0o600),
	)
	destination := filepath.Join(t.TempDir(), "chaindb")
	require.NoError(t, materialized.CopyVerifiedPrefix(
		t.Context(), destination, smaller,
	))
	require.NoError(t, materialized.Close())

	assertCopiedPrefix(t, destination, smaller)
	assert.NoFileExists(
		t,
		filepath.Join(destination, "immutable", "not-certified"),
	)
	assert.NoDirExists(t, filepath.Join(destination, "ledger"))
}

func TestCopyVerifiedPrefixRejectsUnverifiedViews(t *testing.T) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 1)

	tests := map[string]func(*CertifiedImmutablePrefix){
		"identity": func(p *CertifiedImmutablePrefix) { p.Artifact.Beacon.Epoch++ },
		"digest subset": func(p *CertifiedImmutablePrefix) {
			p.Digests["00000.chunk"] = fmt.Sprintf("%064x", 1)
		},
		"terminal point":  func(p *CertifiedImmutablePrefix) { p.Tip.Slot++ },
		"larger boundary": func(p *CertifiedImmutablePrefix) { p.LastImmutable++ },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			candidate := cloneCertifiedImmutablePrefix(prefix)
			mutate(candidate)
			destination := filepath.Join(t.TempDir(), "chaindb")
			err := materialized.CopyVerifiedPrefix(
				t.Context(), destination, candidate,
			)
			require.Error(t, err)
			assert.NoDirExists(t, destination)
		})
	}

	destination := filepath.Join(t.TempDir(), "chaindb")
	err := materialized.CopyVerifiedPrefix(t.Context(), destination, nil)
	require.ErrorContains(t, err, "nil prefix")
	assert.NoDirExists(t, destination)
}

func TestCopyVerifiedPrefixRejectsUnsafeDestinations(t *testing.T) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)

	t.Run("nonempty", func(t *testing.T) {
		destination := filepath.Join(t.TempDir(), "chaindb")
		require.NoError(t, os.Mkdir(destination, 0o700))
		marker := filepath.Join(destination, "keep")
		require.NoError(t, os.WriteFile(marker, []byte("keep"), 0o600))
		err := materialized.CopyVerifiedPrefix(t.Context(), destination, prefix)
		require.Error(t, err)
		assert.FileExists(t, marker)
	})

	t.Run("symlink", func(t *testing.T) {
		parent := t.TempDir()
		target := filepath.Join(parent, "target")
		require.NoError(t, os.Mkdir(target, 0o700))
		destination := filepath.Join(parent, "chaindb")
		if err := os.Symlink(target, destination); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		err := materialized.CopyVerifiedPrefix(t.Context(), destination, prefix)
		require.Error(t, err)
		assert.Empty(t, mustReadDir(t, target))
	})

	t.Run("inside source", func(t *testing.T) {
		destination := filepath.Join(materialized.owned.path, "export")
		err := materialized.CopyVerifiedPrefix(t.Context(), destination, prefix)
		require.ErrorContains(t, err, "overlaps")
		assert.NoDirExists(t, destination)
	})

	t.Run("contains source", func(t *testing.T) {
		destination := filepath.Dir(materialized.owned.path)
		err := materialized.CopyVerifiedPrefix(t.Context(), destination, prefix)
		require.ErrorContains(t, err, "overlaps")
		assert.DirExists(t, materialized.owned.path)
	})

	t.Run("source symlink alias", func(t *testing.T) {
		parent := t.TempDir()
		alias := filepath.Join(parent, "source")
		if err := os.Symlink(materialized.owned.path, alias); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		destination := filepath.Join(alias, "export")
		err := materialized.CopyVerifiedPrefix(t.Context(), destination, prefix)
		require.ErrorContains(t, err, "overlaps")
		assert.NoDirExists(t, filepath.Join(materialized.owned.path, "export"))
	})

	t.Run("sibling prefix", func(t *testing.T) {
		destination := materialized.owned.path + "-export"
		require.NoError(t, os.Mkdir(destination, 0o700))
		require.NoError(t, materialized.CopyVerifiedPrefix(
			t.Context(), destination, prefix,
		))
		assertCopiedPrefix(t, destination, prefix)
	})
}

func TestCopyVerifiedPrefixRejectsChangedSource(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name   string
		mutate func(*testing.T, *os.Root)
	}{
		{
			name: "altered bytes",
			mutate: func(t *testing.T, root *os.Root) {
				require.NoError(t, root.WriteFile(
					"00000.chunk", []byte("altered"), 0o600,
				))
			},
		},
		{
			name: "symlink",
			mutate: func(t *testing.T, root *os.Root) {
				content, err := root.ReadFile("00000.chunk")
				require.NoError(t, err)
				require.NoError(t, root.WriteFile(
					"same-bytes", content, 0o600,
				))
				require.NoError(t, root.Remove("00000.chunk"))
				if err := root.Symlink("same-bytes", "00000.chunk"); err != nil {
					t.Skipf("symlinks unavailable: %v", err)
				}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			materialized, prefix := materializedCopyFixture(t, 0)
			test.mutate(t, materialized.root)
			destination := filepath.Join(t.TempDir(), "chaindb")
			err := materialized.CopyVerifiedPrefix(
				t.Context(), destination, prefix,
			)
			require.Error(t, err)
			assert.NoDirExists(t, destination)
		})
	}
}

func TestCopyVerifiedPrefixRejectsHardLinkedSource(t *testing.T) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)
	alias := filepath.Join(t.TempDir(), "source-alias")
	requireHardLink(
		t,
		filepath.Join(materialized.root.Name(), "00000.chunk"),
		alias,
	)
	destination := filepath.Join(t.TempDir(), "chaindb")
	err := materialized.CopyVerifiedPrefix(t.Context(), destination, prefix)
	require.ErrorContains(t, err, "links")
	assert.NoDirExists(t, destination)
}

func TestCopyVerifiedPrefixRejectsHardLinkedStagingFile(t *testing.T) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)
	parent := t.TempDir()
	destination := filepath.Join(parent, "chaindb")
	alias := filepath.Join(t.TempDir(), "staging-alias")
	var once sync.Once
	var linkErr error
	err := materialized.copyVerifiedPrefix(
		t.Context(), destination, prefix, certifiedPrefixCopyConfig{
			afterFile: func(name string) error {
				once.Do(func() {
					staging := findCopyStagingDir(t, parent)
					linkErr = os.Link(
						filepath.Join(staging, "immutable", name), alias,
					)
				})
				return linkErr
			},
		},
	)
	if linkErr != nil {
		t.Skipf("hard links unavailable: %v", linkErr)
	}
	require.ErrorContains(t, err, "links")
	assert.NoDirExists(t, destination)
	require.NoError(t, os.WriteFile(alias, []byte("changed"), 0o600))
	data, readErr := os.ReadFile(alias)
	require.NoError(t, readErr)
	assert.Equal(t, []byte("changed"), data)
}

func TestCopyVerifiedPrefixRejectsHardLinkAddedAfterPublishedHash(
	t *testing.T,
) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)
	destination := filepath.Join(t.TempDir(), "chaindb")
	alias := filepath.Join(t.TempDir(), "published-alias")
	var once sync.Once
	var mutationErr error
	err := materialized.copyVerifiedPrefix(
		t.Context(), destination, prefix, certifiedPrefixCopyConfig{
			afterPublishedFile: func(name string) error {
				once.Do(func() {
					mutationErr = os.Link(
						filepath.Join(destination, "immutable", name), alias,
					)
					if mutationErr == nil {
						mutationErr = os.WriteFile(
							alias, []byte("changed after hash"), 0o600,
						)
					}
				})
				return mutationErr
			},
		},
	)
	if mutationErr != nil {
		t.Skipf("hard links unavailable: %v", mutationErr)
	}
	require.ErrorContains(t, err, "links")
	assert.NoDirExists(t, destination)
	data, readErr := os.ReadFile(alias)
	require.NoError(t, readErr)
	assert.Equal(t, []byte("changed after hash"), data)
}

func TestCopyVerifiedPrefixRejectsPublishedFileSubstitutionAfterHash(
	t *testing.T,
) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)
	destination := filepath.Join(t.TempDir(), "chaindb")
	var once sync.Once
	var substitutionErr error
	err := materialized.copyVerifiedPrefix(
		t.Context(), destination, prefix, certifiedPrefixCopyConfig{
			afterPublishedFile: func(name string) error {
				once.Do(func() {
					original := filepath.Join(destination, "immutable", name)
					substitutionErr = os.Rename(original, original+".moved")
					if substitutionErr == nil {
						substitutionErr = os.WriteFile(
							original, []byte("substituted after hash"), 0o600,
						)
					}
				})
				return substitutionErr
			},
		},
	)
	require.NoError(t, substitutionErr)
	require.ErrorContains(t, err, "changed after verification")
	assert.NoDirExists(t, destination)
}

func TestCopyVerifiedPrefixCleansFailureAndCancellation(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name string
		run  func(context.CancelFunc) certifiedPrefixCopyConfig
	}{
		{
			name: "copy failure",
			run: func(context.CancelFunc) certifiedPrefixCopyConfig {
				return certifiedPrefixCopyConfig{
					afterFile: func(string) error { return errors.New("injected failure") },
				}
			},
		},
		{
			name: "cancellation",
			run: func(cancel context.CancelFunc) certifiedPrefixCopyConfig {
				return certifiedPrefixCopyConfig{
					afterFile: func(string) error { cancel(); return nil },
				}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			materialized, prefix := materializedCopyFixture(t, 1)
			parent := t.TempDir()
			destination := filepath.Join(parent, "chaindb")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := materialized.copyVerifiedPrefix(
				ctx, destination, prefix, test.run(cancel),
			)
			require.Error(t, err)
			assert.Empty(t, mustReadDir(t, parent))
		})
	}
}

func TestCopyVerifiedPrefixRefusesDestinationSubstitution(t *testing.T) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)
	parent := t.TempDir()
	destination := filepath.Join(parent, "chaindb")
	marker := filepath.Join(destination, "keep")
	err := materialized.copyVerifiedPrefix(
		t.Context(), destination, prefix, certifiedPrefixCopyConfig{
			beforePublish: func() error {
				if err := os.Mkdir(destination, 0o700); err != nil {
					return err
				}
				return os.WriteFile(marker, []byte("keep"), 0o600)
			},
		},
	)
	require.Error(t, err)
	assert.FileExists(t, marker)
	entries := mustReadDir(t, parent)
	require.Len(t, entries, 1)
	assert.Equal(t, "chaindb", entries[0].Name())
}

func TestCopyVerifiedPrefixReverifiesPublishedBytes(t *testing.T) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)
	destination := filepath.Join(t.TempDir(), "chaindb")
	err := materialized.copyVerifiedPrefix(
		t.Context(), destination, prefix, certifiedPrefixCopyConfig{
			afterPublish: func() error {
				return os.WriteFile(
					filepath.Join(destination, "immutable", "00000.chunk"),
					[]byte("changed after publication"),
					0o600,
				)
			},
		},
	)
	require.Error(t, err)
	assert.NoDirExists(t, destination)
}

func TestCopyVerifiedPrefixRefusesSubstitutionDuringPublishedVerification(
	t *testing.T,
) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("Windows refuses to rename a directory with retained handles")
	}
	materialized, prefix := materializedCopyFixture(t, 0)
	parent := t.TempDir()
	destination := filepath.Join(parent, "chaindb")
	moved := filepath.Join(parent, "moved")
	marker := filepath.Join(destination, "keep")
	var once sync.Once
	var substitutionErr error
	err := materialized.copyVerifiedPrefix(
		t.Context(), destination, prefix, certifiedPrefixCopyConfig{
			afterPublishedFile: func(string) error {
				once.Do(func() {
					substitutionErr = os.Rename(destination, moved)
					if substitutionErr == nil {
						substitutionErr = os.Mkdir(destination, 0o700)
					}
					if substitutionErr == nil {
						substitutionErr = os.WriteFile(
							marker, []byte("keep"), 0o600,
						)
					}
				})
				return substitutionErr
			},
		},
	)
	require.NoError(t, substitutionErr)
	require.ErrorContains(t, err, "destination changed")
	assert.FileExists(t, marker)
	assert.Empty(t, mustReadDir(t, moved), "captured output must be emptied")
}

func TestCopyVerifiedPrefixReportsCleanupFailure(t *testing.T) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)
	parent := t.TempDir()
	destination := filepath.Join(parent, "chaindb")
	primaryErr := errors.New("injected copy failure")
	cleanupErr := errors.New("injected cleanup failure")
	err := materialized.copyVerifiedPrefix(
		t.Context(), destination, prefix, certifiedPrefixCopyConfig{
			afterFile: func(string) error { return primaryErr },
			cleanupStaging: func(owned *bootstrapDir) error {
				return errors.Join(owned.cleanup(), cleanupErr)
			},
		},
	)
	require.ErrorIs(t, err, primaryErr)
	require.ErrorIs(t, err, cleanupErr)
	assert.Empty(t, mustReadDir(t, parent))
}

func TestCopyVerifiedPrefixSerializesClose(t *testing.T) {
	t.Parallel()
	materialized, prefix := materializedCopyFixture(t, 0)
	destination := filepath.Join(t.TempDir(), "chaindb")
	reached := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	copyResult := make(chan error, 1)
	go func() {
		copyResult <- materialized.copyVerifiedPrefix(
			t.Context(), destination, prefix, certifiedPrefixCopyConfig{
				afterFile: func(string) error {
					once.Do(func() { close(reached) })
					<-release
					return nil
				},
			},
		)
	}()
	testutil.RequireReceive(t, reached, time.Second, "copy reached test gate")

	closeResult := make(chan error, 1)
	closeStarted := make(chan struct{})
	go func() {
		close(closeStarted)
		closeResult <- materialized.Close()
	}()
	testutil.RequireReceive(t, closeStarted, time.Second, "close started")
	testutil.RequireNoReceive(
		t, closeResult, 50*time.Millisecond, "Close returned during copy",
	)
	close(release)
	require.NoError(t, testutil.RequireReceive(
		t, copyResult, time.Second, "copy completed",
	))
	require.NoError(t, testutil.RequireReceive(
		t, closeResult, time.Second, "close completed",
	))
	assertCopiedPrefix(t, destination, prefix)

	err := materialized.CopyVerifiedPrefix(
		t.Context(), filepath.Join(t.TempDir(), "after-close"), prefix,
	)
	require.ErrorIs(t, err, ErrMaterializedCertifiedPrefixClosed)
}

func mustReadDir(t *testing.T, path string) []os.DirEntry {
	t.Helper()
	entries, err := os.ReadDir(path)
	require.NoError(t, err)
	return entries
}
