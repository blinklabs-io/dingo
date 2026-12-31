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
	"slices"
	"testing"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

// retag points tag at an already published index.
func retag(t *testing.T, repo *fakeRepo, desc ocispec.Descriptor, tag string) {
	t.Helper()
	require.NoError(t, repo.Tag(context.Background(), desc, tag))
	repo.tags = append(repo.tags, tag)
}

func TestPrepareRefusesVersionTagThatNamesAnotherRelease(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	old := publish(t, h.repo, demoRelease("v0.1.0"))
	h.signer.signIndex(t, h.repo, old)
	retag(t, h.repo, old, "v0.3.0")

	_, err := h.mgr.Prepare(context.Background(), h.ref("v0.3.0"))
	require.Error(t, err)
	require.ErrorContains(t, err, `tag "v0.3.0"`)
	require.ErrorContains(t, err, `version "v0.1.0"`)

	// The release is still reachable under its own tag, by digest, and
	// under a tag that is not a version.
	retag(t, h.repo, old, "latest")
	for _, ref := range []string{
		h.ref("v0.1.0"), h.ref("latest"), testRepository + "@" + old.Digest.String(),
	} {
		c, err := h.mgr.Prepare(context.Background(), ref)
		require.NoError(t, err, ref)
		require.Equal(t, "v0.1.0", c.Manifest.Version)
	}
}

func TestCheckUpdateWithoutTagRefusesReleaseNotNewerThanInstalled(t *testing.T) {
	t.Parallel()
	install := func(t *testing.T, h *harness, version string) {
		t.Helper()
		h.signer.signIndex(t, h.repo, publish(t, h.repo, demoRelease(version)))
		c, err := h.mgr.Prepare(context.Background(), h.ref(version))
		require.NoError(t, err)
		_, err = h.mgr.Install(c, c.Declared())
		require.NoError(t, err)
	}

	t.Run("older", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t)
		h.signer.signIndex(t, h.repo, publish(t, h.repo, demoRelease("v0.3.0")))
		install(t, h, "v0.5.0")
		// The installed release is no longer the highest tag.
		h.repo.tags = slices.DeleteFunc(h.repo.tags, func(s string) bool { return s == "v0.5.0" })

		_, err := h.mgr.CheckUpdate(context.Background(), "demo", "")
		require.Error(t, err)
		require.ErrorContains(t, err, "v0.3.0")
		require.ErrorContains(t, err, "v0.5.0")
		require.ErrorContains(t, err, "older")

		// Naming the older tag is still allowed.
		up, err := h.mgr.CheckUpdate(context.Background(), "demo", "v0.3.0")
		require.NoError(t, err)
		require.Equal(t, "v0.3.0", up.Candidate.Manifest.Version)
	})

	t.Run("installed version cannot be ordered", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t)
		h.signer.signIndex(t, h.repo, publish(t, h.repo, demoRelease("v0.5.0")))
		// A release with a prerelease suffix is installed by its own tag, so
		// the plain v0.5.0 tag is the highest version tag and looks older.
		install(t, h, "v0.6.0-rc1")

		_, err := h.mgr.CheckUpdate(context.Background(), "demo", "")
		require.Error(t, err)
		require.ErrorContains(t, err, "v0.6.0-rc1")
		require.ErrorContains(t, err, "--to")

		// Naming the release is still allowed.
		up, err := h.mgr.CheckUpdate(context.Background(), "demo", "v0.5.0")
		require.NoError(t, err)
		require.Equal(t, "v0.5.0", up.Candidate.Manifest.Version)
	})

	t.Run("same release", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t)
		install(t, h, "v0.5.0")
		up, err := h.mgr.CheckUpdate(context.Background(), "demo", "")
		require.NoError(t, err)
		require.False(t, up.Newer)
	})

	t.Run("newer", func(t *testing.T) {
		t.Parallel()
		h := newHarness(t)
		install(t, h, "v0.5.0")
		h.signer.signIndex(t, h.repo, publish(t, h.repo, demoRelease("v0.6.0")))
		up, err := h.mgr.CheckUpdate(context.Background(), "demo", "")
		require.NoError(t, err)
		require.True(t, up.Newer)
	})
}
