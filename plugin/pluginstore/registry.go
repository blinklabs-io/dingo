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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/retry"
)

const (
	// ArtifactType is the artifact type of a plugin index and of each of its
	// platform manifests.
	ArtifactType = "application/vnd.blinklabs.dingo.plugin.v0"
	// LayerMediaType is the media type of a platform's layer.
	LayerMediaType = "application/vnd.blinklabs.dingo.plugin.layer.v0.tar+gzip"

	maxDocumentBytes = 4 << 20
)

// Repository is the read side of an OCI repository: resolving references,
// fetching content and finding the referrers of a descriptor.
type Repository interface {
	oras.ReadOnlyGraphTarget
}

// Connector opens the repository named like registry.example/org/name.
type Connector func(ctx context.Context, repository string) (Repository, error)

// RemoteConnector connects to a registry over HTTPS, anonymously. Public
// registries such as ghcr.io hand an anonymous client a pull token.
func RemoteConnector() Connector {
	return func(_ context.Context, repository string) (Repository, error) {
		repo, err := remote.NewRepository(repository)
		if err != nil {
			return nil, fmt.Errorf("open repository %q: %w", repository, err)
		}
		repo.Client = &auth.Client{
			Client: retry.DefaultClient,
			Cache:  auth.NewCache(),
			Header: http.Header{"User-Agent": {"dingo-plugin"}},
		}
		return repo, nil
	}
}

// SplitReference splits ref into the repository and its tag or digest. A
// reference without either is refused, so an install is never "whatever the
// registry calls latest".
func SplitReference(ref string) (repository, reference string, err error) {
	parsed, err := registry.ParseReference(ref)
	if err != nil {
		return "", "", fmt.Errorf("invalid plugin reference %q: %w", ref, err)
	}
	if parsed.Reference == "" {
		return "", "", fmt.Errorf(
			"plugin reference %q has no tag or digest", ref,
		)
	}
	return parsed.Registry + "/" + parsed.Repository, parsed.Reference, nil
}

// Artifact is a plugin release fetched for one platform.
type Artifact struct {
	// Repository is the reference without a tag.
	Repository string
	// Digest is the digest of the signed index.
	Digest string
	// Platform is the os/arch of the layer.
	Platform string
	Manifest Manifest
	files    layerFiles
	// descriptor is the index descriptor, kept to verify its signature.
	descriptor ocispec.Descriptor
}

// ManifestJSON is the manifest.json as shipped.
func (a *Artifact) ManifestJSON() []byte { return a.files.manifest }

// BinarySize is the size of the plugin executable.
func (a *Artifact) BinarySize() int { return len(a.files.binary) }

func fetchJSON(
	ctx context.Context, repo Repository, desc ocispec.Descriptor, into any,
) error {
	if desc.Size > maxDocumentBytes {
		return fmt.Errorf("%s document is %d bytes", desc.MediaType, desc.Size)
	}
	data, err := content.FetchAll(ctx, repo, desc)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, into)
}

// resolveIndex resolves reference and reads the index it names. It checks the
// index and nothing it points at; the signature is verified over the digest
// before any platform content is fetched.
func resolveIndex(
	ctx context.Context, repo Repository, reference string,
) (ocispec.Descriptor, ocispec.Index, error) {
	desc, err := repo.Resolve(ctx, reference)
	if err != nil {
		return desc, ocispec.Index{}, fmt.Errorf("resolve %q: %w", reference, err)
	}
	if desc.MediaType != ocispec.MediaTypeImageIndex {
		return desc, ocispec.Index{}, fmt.Errorf(
			"%q is a %s, not a plugin image index", reference, desc.MediaType,
		)
	}
	var index ocispec.Index
	if err := fetchJSON(ctx, repo, desc, &index); err != nil {
		return desc, index, fmt.Errorf("read index %s: %w", desc.Digest, err)
	}
	if index.ArtifactType != ArtifactType {
		return desc, index, fmt.Errorf(
			"%q has artifact type %q, not %q",
			reference, index.ArtifactType, ArtifactType,
		)
	}
	return desc, index, nil
}

// fetchPlatform reads the platform's manifest and layer from an index whose
// signature has already been verified. Every descriptor is checked against
// its digest and size by content.FetchAll, so the unpacked files are covered
// by the signed index digest.
func fetchPlatform(
	ctx context.Context,
	repo Repository,
	desc ocispec.Descriptor,
	index ocispec.Index,
	name, platform string,
) (*Artifact, error) {
	var entry *ocispec.Descriptor
	for i := range index.Manifests {
		p := index.Manifests[i].Platform
		if p != nil && p.OS+"/"+p.Architecture == platform {
			entry = &index.Manifests[i]
			break
		}
	}
	if entry == nil {
		return nil, fmt.Errorf(
			"plugin has no build for %s (has %s)",
			platform, strings.Join(platformList(index), ", "),
		)
	}
	if entry.ArtifactType != "" && entry.ArtifactType != ArtifactType {
		return nil, fmt.Errorf(
			"%s entry has artifact type %q", platform, entry.ArtifactType,
		)
	}
	var m ocispec.Manifest
	if err := fetchJSON(ctx, repo, *entry, &m); err != nil {
		return nil, fmt.Errorf("read %s manifest: %w", platform, err)
	}
	if m.ArtifactType != ArtifactType {
		return nil, fmt.Errorf(
			"%s manifest has artifact type %q", platform, m.ArtifactType,
		)
	}
	if len(m.Layers) != 1 || m.Layers[0].MediaType != LayerMediaType {
		return nil, fmt.Errorf(
			"%s manifest must have exactly one %s layer", platform, LayerMediaType,
		)
	}
	layer := m.Layers[0]
	if layer.Size <= 0 || layer.Size > maxBinaryBytes+maxManifestBytes {
		return nil, fmt.Errorf("%s layer is %d bytes", platform, layer.Size)
	}
	rc, err := repo.Fetch(ctx, layer)
	if err != nil {
		return nil, fmt.Errorf("fetch %s layer: %w", platform, err)
	}
	defer rc.Close()
	data, err := content.ReadAll(rc, layer)
	if err != nil {
		return nil, fmt.Errorf("read %s layer: %w", platform, err)
	}
	files, err := readLayer(bytes.NewReader(data), name)
	if err != nil {
		return nil, err
	}
	manifest, err := ParseManifest(files.manifest)
	if err != nil {
		return nil, err
	}
	if manifest.Name != name {
		return nil, fmt.Errorf(
			"manifest names plugin %q but the repository is for %q",
			manifest.Name, name,
		)
	}
	if !manifest.Supports(platform) {
		return nil, fmt.Errorf("manifest does not declare %s", platform)
	}
	return &Artifact{
		Digest:     desc.Digest.String(),
		Platform:   platform,
		Manifest:   manifest,
		files:      files,
		descriptor: desc,
	}, nil
}

// NameFromRepository returns the plugin name of a repository whose last path
// element is dingo-plugin-<name>.
func NameFromRepository(repository string) (string, error) {
	base := repository[strings.LastIndex(repository, "/")+1:]
	name, ok := strings.CutPrefix(base, "dingo-plugin-")
	if !ok {
		return "", fmt.Errorf(
			"repository %q is not named dingo-plugin-<name>", repository,
		)
	}
	if err := ValidateName(name); err != nil {
		return "", err
	}
	return name, nil
}

// platformList is the sorted os/arch list an index declares, for messages.
func platformList(index ocispec.Index) []string {
	var out []string
	for _, e := range index.Manifests {
		if e.Platform != nil {
			out = append(out, e.Platform.OS+"/"+e.Platform.Architecture)
		}
	}
	slices.Sort(out)
	return out
}

var errNoTags = errors.New("repository has no release tags")

// latestTag returns the highest vX.Y.Z tag of the repository.
func latestTag(ctx context.Context, repo Repository) (string, error) {
	lister, ok := repo.(registry.TagLister)
	if !ok {
		return "", errors.New("repository cannot list tags")
	}
	var best string
	err := lister.Tags(ctx, "", func(tags []string) error {
		for _, t := range tags {
			if _, ok := parseSemver(t); !ok {
				continue
			}
			if best == "" || compareSemver(t, best) > 0 {
				best = t
			}
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("list tags: %w", err)
	}
	if best == "" {
		return "", errNoTags
	}
	return best, nil
}

func parseSemver(tag string) ([3]int, bool) {
	var v [3]int
	rest, ok := strings.CutPrefix(tag, "v")
	if !ok {
		return v, false
	}
	parts := strings.Split(rest, ".")
	if len(parts) != 3 {
		return v, false
	}
	for i, p := range parts {
		if p == "" || (len(p) > 1 && p[0] == '0') {
			return v, false
		}
		n := 0
		for _, c := range p {
			if c < '0' || c > '9' {
				return v, false
			}
			n = n*10 + int(c-'0')
			if n > 1<<30 {
				return v, false
			}
		}
		v[i] = n
	}
	return v, true
}

func compareSemver(a, b string) int {
	va, _ := parseSemver(a)
	vb, _ := parseSemver(b)
	return compareVersions(va, vb)
}

func compareVersions(a, b [3]int) int {
	for i := range a {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	return 0
}
