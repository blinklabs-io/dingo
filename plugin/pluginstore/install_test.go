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
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func demoRelease(version string) release {
	return release{
		name:        "demo",
		version:     version,
		binary:      []byte("#!/bin/sh\necho " + version + "\n"),
		permissions: `{"networkConnect":["127.0.0.1:5432"],"maxOpenFiles":64}`,
	}
}

func TestInstallSignedReleasePinsDigestAndFiles(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	index := publish(t, h.repo, demoRelease("v0.1.0"))
	h.signer.signIndex(t, h.repo, index)

	c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.NoError(t, err)
	require.Equal(t, index.Digest.String(), c.Digest)
	require.Equal(t, releaseSubject, c.Signer.Subject)
	require.Equal(t, []string{"127.0.0.1:5432"}, c.Declared().NetworkConnect)
	require.NoDirExists(t, h.mgr.Store.Dir, "Prepare must not write")

	entry, err := h.mgr.Install(c, c.Declared())
	require.NoError(t, err)
	require.Equal(t, testRepository, entry.Reference)
	require.Equal(t, index.Digest.String(), entry.Digest)

	lock, err := LoadLock(h.mgr.LockPath)
	require.NoError(t, err)
	launch, err := h.mgr.Store.Resolve(lock, "demo")
	require.NoError(t, err)
	require.Equal(
		t,
		filepath.Join(
			h.mgr.Store.Dir, "demo", index.Digest.Encoded(), "dingo-plugin-demo",
		),
		launch.Command,
	)
	require.Equal(t, uint32(64), launch.Permissions.MaxOpenFiles)
}

func TestPrepareRefusesReleaseWithoutTrustedSignature(t *testing.T) {
	t.Parallel()
	for name, sign := range map[string]func(*harness, *testing.T, release){
		"unsigned": func(*harness, *testing.T, release) {},
		"another repository's workflow": func(h *harness, t *testing.T, r release) {
			idx, err := h.repo.Resolve(context.Background(), r.version)
			require.NoError(t, err)
			h.signer.sign(t, h.repo, idx,
				"https://github.com/someone/else/.github/workflows/release.yml@refs/tags/v0.1.0",
				idx.Digest)
		},
		"a branch rather than a tag": func(h *harness, t *testing.T, r release) {
			idx, err := h.repo.Resolve(context.Background(), r.version)
			require.NoError(t, err)
			h.signer.sign(t, h.repo, idx,
				"https://github.com/blinklabs-io/dingo-plugins/.github/workflows/release.yml@refs/heads/main",
				idx.Digest)
		},
		"an attestation of another digest": func(h *harness, t *testing.T, r release) {
			idx, err := h.repo.Resolve(context.Background(), r.version)
			require.NoError(t, err)
			other := publish(t, h.repo, demoRelease("v9.9.9"))
			h.signer.sign(t, h.repo, idx, releaseSubject, other.Digest)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t)
			rel := demoRelease("v0.1.0")
			publish(t, h.repo, rel)
			sign(h, t, rel)
			_, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
			require.Error(t, err)
			require.NoDirExists(t, h.mgr.Store.Dir)
		})
	}
}

func TestPrepareAcceptsConfiguredThirdPartyIdentity(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	index := publish(t, h.repo, demoRelease("v0.1.0"))
	const other = "https://github.com/acme/plugins/.github/workflows/r.yml@refs/tags/v1.0.0"
	h.signer.sign(t, h.repo, index, other, index.Digest)

	_, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.Error(t, err, "default policy accepts only Blink Labs")

	h.mgr.Policy = TrustPolicy{Identities: []Identity{{
		Issuer:  GitHubActionsIssuer,
		Subject: `https://github\.com/acme/plugins/`,
	}}}
	_, err = h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.Error(t, err, "a pattern must match the whole subject, not part of it")

	h.mgr.Policy = TrustPolicy{Identities: []Identity{{
		Issuer:  GitHubActionsIssuer,
		Subject: `https://github\.com/acme/plugins/.*`,
	}}}
	c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.NoError(t, err)
	require.Equal(t, other, c.Signer.Subject)
}

func TestPrepareRefusesTamperedContent(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	rel := demoRelease("v0.1.0")
	index := publish(t, h.repo, rel)
	h.signer.signIndex(t, h.repo, index)

	// The registry serves different layer bytes than the signed manifest
	// names.
	layer := tarGz(t, [][2]string{
		{BinaryName("demo"), "evil"},
		{"manifest.json", string(rel.manifestJSON())},
	})
	for _, d := range h.layerDigests(t, index) {
		h.repo.tamper[d] = layer
	}
	_, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.Error(t, err)
	require.NoDirExists(t, h.mgr.Store.Dir)
}

func TestPrepareRefusesMalformedReleases(t *testing.T) {
	t.Parallel()
	good := string(demoRelease("v0.1.0").manifestJSON())
	cases := map[string]release{
		"an extra file in the layer": {
			name: "demo", version: "v0.1.0",
			layer: [][2]string{
				{BinaryName("demo"), "x"}, {"manifest.json", good}, {"extra", "y"},
			},
		},
		"a path traversal": {
			name: "demo", version: "v0.1.0",
			layer: [][2]string{
				{"../" + BinaryName("demo"), "x"}, {"manifest.json", good},
			},
		},
		"a missing manifest": {
			name: "demo", version: "v0.1.0",
			layer: [][2]string{{BinaryName("demo"), "x"}},
		},
		"a manifest for another plugin": {
			name: "demo", version: "v0.1.0",
			layer: [][2]string{
				{BinaryName("demo"), "x"},
				{"manifest.json", string(release{name: "other", version: "v0.1.0"}.manifestJSON())},
			},
		},
		"a manifest that omits the platform": {
			name: "demo", version: "v0.1.0", binary: []byte("x"),
			layer: [][2]string{
				{BinaryName("demo"), "x"},
				{"manifest.json", string(release{
					name: "demo", version: "v0.1.0", platforms: []string{"plan9/arm"},
				}.manifestJSON())},
			},
		},
		"a permission this host does not know": {
			name: "demo", version: "v0.1.0", binary: []byte("x"),
			permissions: `{"rootAccess":["/"]}`,
		},
	}
	for name, rel := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t)
			index := publish(t, h.repo, rel)
			h.signer.signIndex(t, h.repo, index)
			_, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
			require.Error(t, err)
		})
	}
}

func TestPrepareRefusesPlatformWithoutBuild(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	index := publish(t, h.repo, demoRelease("v0.1.0"))
	h.signer.signIndex(t, h.repo, index)
	h.mgr.Platform = "windows/arm64"
	_, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.ErrorContains(t, err, "no build for windows/arm64")
}

func TestPrepareRefusesReferenceWithoutTagOrDigest(t *testing.T) {
	t.Parallel()
	_, _, err := SplitReference(testRepository)
	require.ErrorContains(t, err, "no tag or digest")
	repo, reference, err := SplitReference(testRepository + ":v1.2.3")
	require.NoError(t, err)
	require.Equal(t, testRepository, repo)
	require.Equal(t, "v1.2.3", reference)
}

func TestInstalledFilesMustMatchLock(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) (*harness, *Lock, string) {
		h := newHarness(t)
		index := publish(t, h.repo, demoRelease("v0.1.0"))
		h.signer.signIndex(t, h.repo, index)
		c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
		require.NoError(t, err)
		_, err = h.mgr.Install(c, c.Declared())
		require.NoError(t, err)
		lock, err := LoadLock(h.mgr.LockPath)
		require.NoError(t, err)
		dir, err := h.mgr.Store.Path("demo", c.Digest)
		require.NoError(t, err)
		return h, lock, dir
	}
	t.Run("intact", func(t *testing.T) {
		t.Parallel()
		h, lock, _ := setup(t)
		_, err := h.mgr.Store.Resolve(lock, "demo")
		require.NoError(t, err)
	})
	for name, damage := range map[string]func(t *testing.T, dir string){
		"a replaced executable": func(t *testing.T, dir string) {
			require.NoError(t, os.WriteFile(
				filepath.Join(dir, "dingo-plugin-demo"), []byte("evil"), 0o755,
			))
		},
		"a replaced manifest": func(t *testing.T, dir string) {
			require.NoError(t, os.WriteFile(
				filepath.Join(dir, "manifest.json"), []byte("{}"), 0o644,
			))
		},
		"a symlinked executable": func(t *testing.T, dir string) {
			bin := filepath.Join(dir, "dingo-plugin-demo")
			real := filepath.Join(dir, "real")
			require.NoError(t, os.Rename(bin, real))
			require.NoError(t, os.Symlink(real, bin))
		},
		"a group-writable executable": func(t *testing.T, dir string) {
			require.NoError(t, os.Chmod(filepath.Join(dir, "dingo-plugin-demo"), 0o775))
		},
		"a removed release": func(t *testing.T, dir string) {
			require.NoError(t, os.RemoveAll(dir))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h, lock, dir := setup(t)
			damage(t, dir)
			_, err := h.mgr.Store.Resolve(lock, "demo")
			require.ErrorContains(t, err, "does not match the plugin lock")
			require.Error(t, h.mgr.Verify(context.Background(), "demo", false))
		})
	}
	t.Run("a plugin the lock does not name", func(t *testing.T) {
		t.Parallel()
		h, lock, _ := setup(t)
		_, err := h.mgr.Store.Resolve(lock, "other")
		require.ErrorContains(t, err, "not in the plugin lock")
	})
}

func TestNarrowedGrantSurvivesLockRoundTrip(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	index := publish(t, h.repo, demoRelease("v0.1.0"))
	h.signer.signIndex(t, h.repo, index)
	c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.NoError(t, err)

	// Grant nothing: no network, and the manifest's open-file ceiling.
	_, err = h.mgr.Install(c, plugin.Permissions{
		NetworkConnect: []string{}, MaxOpenFiles: 8,
	})
	require.NoError(t, err)

	lock, err := LoadLock(h.mgr.LockPath)
	require.NoError(t, err)
	launch, err := h.mgr.Store.Resolve(lock, "demo")
	require.NoError(t, err)
	require.NotNil(t, launch.Permissions.NetworkConnect,
		"an empty grant must not read back as 'keep the manifest's'")
	require.Empty(t, launch.Permissions.NetworkConnect)
	require.Equal(t, uint32(8), launch.Permissions.MaxOpenFiles)

	sel, _, err := Resolver{Store: h.mgr.Store, LockPath: h.mgr.LockPath}.
		Apply(plugin.Selection{Provider: "demo"})
	require.NoError(t, err)
	perms := sel.Config["permissions"].(map[string]any)
	require.NotNil(t, perms["networkConnect"])
}

func TestInstallRefusesGrantBeyondManifest(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	index := publish(t, h.repo, demoRelease("v0.1.0"))
	h.signer.signIndex(t, h.repo, index)
	c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.NoError(t, err)
	_, err = h.mgr.Install(c, plugin.Permissions{
		NetworkConnect: []string{"10.0.0.1:22"},
	})
	require.Error(t, err)
	require.NoFileExists(t, h.mgr.LockPath)
}

func TestUpdateFindsNewestReleaseAndFlagsWiderPermissions(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	for _, v := range []string{"v0.1.0", "v0.2.0", "v0.10.0"} {
		rel := demoRelease(v)
		if v == "v0.10.0" {
			rel.permissions = `{"networkConnect":["127.0.0.1:5432","0.0.0.0:80"]}`
		}
		h.signer.signIndex(t, h.repo, publish(t, h.repo, rel))
	}
	h.repo.tags = append(h.repo.tags, "latest", "v1.0", "v0.3.0-rc1")
	c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.NoError(t, err)
	_, err = h.mgr.Install(c, c.Declared())
	require.NoError(t, err)
	oldDir, err := h.mgr.Store.Path("demo", c.Digest)
	require.NoError(t, err)

	up, err := h.mgr.CheckUpdate(context.Background(), "demo", "")
	require.NoError(t, err)
	require.Equal(t, "v0.10.0", up.Candidate.Manifest.Version,
		"v0.10.0 is newer than v0.2.0")
	require.True(t, up.Newer)
	require.True(t, up.Wider)

	same, err := h.mgr.CheckUpdate(context.Background(), "demo", "v0.1.0")
	require.NoError(t, err)
	require.False(t, same.Newer)
	require.False(t, same.Wider)

	narrow, err := h.mgr.CheckUpdate(context.Background(), "demo", "v0.2.0")
	require.NoError(t, err)
	require.True(t, narrow.Newer)
	require.False(t, narrow.Wider)

	_, err = h.mgr.Install(narrow.Candidate, narrow.Candidate.Declared())
	require.NoError(t, err)
	require.NoDirExists(t, oldDir, "the superseded release is removed")
	lock, err := LoadLock(h.mgr.LockPath)
	require.NoError(t, err)
	require.Equal(t, "v0.2.0", lock.Plugins["demo"].Version)
}

func TestListRemoveAndOnlineVerify(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	index := publish(t, h.repo, demoRelease("v0.1.0"))
	h.signer.signIndex(t, h.repo, index)
	c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.NoError(t, err)
	_, err = h.mgr.Install(c, c.Declared())
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(h.mgr.Store.Dir, "stray"), 0o755))

	items, err := h.mgr.List()
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, "demo", items[0].Name)
	require.Equal(t, StateOK, items[0].State)
	require.Equal(t, "stray", items[1].Name)
	require.Equal(t, StateUnlocked, items[1].State)

	require.NoError(t, h.mgr.Verify(context.Background(), "demo", true))

	// A release re-published under the same tag with other bytes no longer
	// matches the locked files.
	lock, err := LoadLock(h.mgr.LockPath)
	require.NoError(t, err)
	entry := lock.Plugins["demo"]
	entry.Binary = sum([]byte("something else"))
	lock.Plugins["demo"] = entry
	require.NoError(t, lock.Save(h.mgr.LockPath))
	require.Error(t, h.mgr.Verify(context.Background(), "demo", false))

	require.NoError(t, h.mgr.Remove("demo"))
	require.NoDirExists(t, filepath.Join(h.mgr.Store.Dir, "demo"))
	lock, err = LoadLock(h.mgr.LockPath)
	require.NoError(t, err)
	require.Empty(t, lock.Plugins)
	require.ErrorContains(t, h.mgr.Remove("demo"), "not installed")
}
