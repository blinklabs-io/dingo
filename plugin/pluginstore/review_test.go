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

package pluginstore

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func installDemo(t *testing.T, h *harness, platform string) LockEntry {
	t.Helper()
	rel := demoRelease("v0.1.0")
	rel.platforms = []string{platform}
	h.signer.signIndex(t, h.repo, publish(t, h.repo, rel))
	h.mgr.Platform = platform
	c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.NoError(t, err)
	entry, err := h.mgr.Install(c, c.Declared())
	require.NoError(t, err)
	return entry
}

func TestVerifyAndUpdateUseThePlatformThatWasInstalled(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	installDemo(t, h, "darwin/arm64")

	// A later command on another host has a different default platform.
	h.mgr.Platform = "linux/amd64"
	require.NoError(t, h.mgr.Verify(context.Background(), "demo", true))
	up, err := h.mgr.CheckUpdate(context.Background(), "demo", "v0.1.0")
	require.NoError(t, err)
	require.Equal(t, "darwin/arm64", up.Candidate.Platform)
}

func TestListDistinguishesMissingFromUnreadableRelease(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs directory permissions that bind the current user")
	}
	h := newHarness(t)
	installDemo(t, h, "linux/amd64")
	pluginDir := filepath.Join(h.mgr.Store.Dir, "demo")

	require.NoError(t, os.Chmod(pluginDir, 0o000))
	t.Cleanup(func() { _ = os.Chmod(pluginDir, 0o755) })
	items, err := h.mgr.List()
	require.NoError(t, err)
	require.Equal(t, StateMismatch, items[0].State, "the release exists but cannot be read")

	require.NoError(t, os.Chmod(pluginDir, 0o755))
	require.NoError(t, os.RemoveAll(pluginDir))
	items, err = h.mgr.List()
	require.NoError(t, err)
	require.Equal(t, StateMissing, items[0].State)
}

func TestCheckRefusesParentsOthersCanWrite(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no group or other write bits")
	}
	h := newHarness(t)
	entry := installDemo(t, h, "linux/amd64")
	_, err := h.mgr.Store.Check("demo", entry)
	require.NoError(t, err)

	pluginDir := filepath.Join(h.mgr.Store.Dir, "demo")
	require.NoError(t, os.Chmod(pluginDir, 0o777)) //nolint:gosec // the case under test
	_, err = h.mgr.Store.Check("demo", entry)
	require.ErrorContains(t, err, "writable")

	require.NoError(t, os.Chmod(pluginDir, 0o755))       //nolint:gosec // restore
	require.NoError(t, os.Chmod(h.mgr.Store.Dir, 0o777)) //nolint:gosec // the case under test
	_, err = h.mgr.Store.Check("demo", entry)
	require.ErrorContains(t, err, "writable")
}

func TestLoadLockRefusesContentAfterTheDocument(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), DefaultLockName)
	require.NoError(t, NewLock().Save(path))
	data, err := os.ReadFile(path)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(path, append(data, []byte("{}")...), 0o644)) //nolint:gosec // test
	_, err = LoadLock(path)
	require.ErrorContains(t, err, "after the lock document")

	require.NoError(t, os.WriteFile(path, append(data, []byte("garbage")...), 0o644)) //nolint:gosec // test
	_, err = LoadLock(path)
	require.Error(t, err)
}

func TestLockGuardSerializesWriters(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	first, err := h.mgr.lockGuard()
	require.NoError(t, err)

	acquired := make(chan struct{})
	go func() {
		second, err := h.mgr.lockGuard()
		if err == nil {
			close(acquired)
			_ = second()
		}
	}()
	testutil.RequireNoReceive(t, acquired, 200*time.Millisecond,
		"a second writer must wait while the first holds the guard")
	require.NoError(t, first())
	testutil.RequireReceive(t, acquired, testutil.AsyncWait,
		"the second writer proceeds once the first releases")
}

func TestResolverRefusesCommandOnNamesThePluginStoreCannotPin(t *testing.T) {
	t.Parallel()
	r := Resolver{
		Store:    Store{Dir: t.TempDir()},
		LockPath: filepath.Join(t.TempDir(), DefaultLockName),
	}
	for _, provider := range []string{"demo.backup", "demo+backup", "Demo"} {
		sel := plugin.Selection{
			Provider: provider,
			Config:   map[string]any{"command": "/usr/local/bin/x"},
		}
		_, _, err := r.Apply(sel)
		require.ErrorContains(t, err, "does not pin", provider)
	}
}

func TestCheckRefusesWritableDirectoryAboveTheStore(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no group or other write bits")
	}
	h := newHarness(t)
	entry := installDemo(t, h, "linux/amd64")

	require.NoError(t, os.Chmod(h.dir, 0o777)) //nolint:gosec // the case under test
	_, err := h.mgr.Store.Check("demo", entry)
	require.ErrorContains(t, err, "writable")
}

func TestCheckFollowsSymlinkedStoreDirectory(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	h := newHarness(t)
	entry := installDemo(t, h, "linux/amd64")
	link := filepath.Join(h.dir, "link")
	require.NoError(t, os.Symlink(h.mgr.Store.Dir, link))

	linked := Store{Dir: link}
	_, err := linked.Check("demo", entry)
	require.NoError(t, err)
}

func TestPutRollbackRestoresThePreviousRelease(t *testing.T) {
	t.Parallel()
	s := Store{Dir: filepath.Join(t.TempDir(), "plugins")}
	digest := "sha256:" + string(bytes.Repeat([]byte("a"), 64))
	_, err := s.put("demo", digest, layerFiles{binary: []byte("old"), manifest: []byte("{}")})
	require.NoError(t, err)

	p, err := s.put("demo", digest, layerFiles{binary: []byte("new"), manifest: []byte("{}")})
	require.NoError(t, err)
	dir, err := s.Path("demo", digest)
	require.NoError(t, err)
	got, err := os.ReadFile(filepath.Join(dir, BinaryName("demo")))
	require.NoError(t, err)
	require.Equal(t, "new", string(got))

	p.Rollback()
	got, err = os.ReadFile(filepath.Join(dir, BinaryName("demo")))
	require.NoError(t, err)
	require.Equal(t, "old", string(got))
	entries, err := os.ReadDir(filepath.Dir(dir))
	require.NoError(t, err)
	require.Len(t, entries, 1, "no leftover backup or temporary directory")
}

func TestCheckWalksAncestorsOfARelativeStorePath(t *testing.T) {
	// Not t.Parallel: t.Chdir changes the process working directory.
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no group or other write bits")
	}
	h := newHarness(t)
	entry := installDemo(t, h, "linux/amd64")
	t.Chdir(filepath.Join(h.dir, "plugins"))
	rel := Store{Dir: "."}

	_, err := rel.Check("demo", entry)
	require.NoError(t, err)

	require.NoError(t, os.Chmod(h.dir, 0o777)) //nolint:gosec // the case under test
	_, err = rel.Check("demo", entry)
	require.ErrorContains(t, err, "writable")
}
