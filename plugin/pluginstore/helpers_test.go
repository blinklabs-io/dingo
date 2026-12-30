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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"testing"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/sigstore/sigstore-go/pkg/testing/ca"
	"github.com/sigstore/sigstore-go/pkg/verify"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/memory"
)

const (
	testRepository = "registry.test/blinklabs-io/dingo-plugin-demo"
	testBundleType = "application/vnd.dev.sigstore.bundle.v0.3+json"
	releaseSubject = "https://github.com/blinklabs-io/dingo-plugins/" +
		".github/workflows/release.yml@refs/tags/v0.1.0"
)

// fakeRepo is an in-memory registry holding one repository. tamper replaces
// the bytes Fetch returns for a digest, which a content-addressed store could
// not otherwise hold.
type fakeRepo struct {
	*memory.Store
	tags   []string
	tamper map[digest.Digest][]byte
	// indexes lets a digest reference resolve, as it does on a registry.
	indexes map[digest.Digest]ocispec.Descriptor
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		Store:   memory.New(),
		tamper:  map[digest.Digest][]byte{},
		indexes: map[digest.Digest]ocispec.Descriptor{},
	}
}

func (f *fakeRepo) Resolve(
	ctx context.Context, reference string,
) (ocispec.Descriptor, error) {
	if d, err := digest.Parse(reference); err == nil {
		if desc, ok := f.indexes[d]; ok {
			return desc, nil
		}
	}
	return f.Store.Resolve(ctx, reference)
}

func (f *fakeRepo) Fetch(
	ctx context.Context, desc ocispec.Descriptor,
) (io.ReadCloser, error) {
	if b, ok := f.tamper[desc.Digest]; ok {
		return io.NopCloser(bytes.NewReader(b)), nil
	}
	return f.Store.Fetch(ctx, desc)
}

func (f *fakeRepo) Tags(
	_ context.Context, _ string, fn func([]string) error,
) error {
	return fn(f.tags)
}

type release struct {
	name        string
	version     string
	binary      []byte
	permissions string
	platforms   []string
	// layer overrides the files packed into the layer.
	layer [][2]string
}

func (r release) manifestJSON() []byte {
	platforms := r.platforms
	if platforms == nil {
		platforms = []string{"linux/amd64", "darwin/arm64"}
	}
	perms := r.permissions
	if perms == "" {
		perms = "{}"
	}
	b, _ := json.Marshal(map[string]any{
		"name":        r.name,
		"version":     r.version,
		"sdk_version": "v0.1.0",
		"platforms":   platforms,
	})
	var m map[string]json.RawMessage
	_ = json.Unmarshal(b, &m)
	m["permissions"] = json.RawMessage(perms)
	out, _ := json.Marshal(m)
	return out
}

func tarGz(t *testing.T, files [][2]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(zw)
	for _, f := range files {
		require.NoError(t, tw.WriteHeader(&tar.Header{
			Name: f[0], Mode: 0o755, Size: int64(len(f[1])), Typeflag: tar.TypeReg,
		}))
		_, err := tw.Write([]byte(f[1]))
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

func push(
	t *testing.T, repo *fakeRepo, mediaType string, data []byte,
) ocispec.Descriptor {
	t.Helper()
	desc := content.NewDescriptorFromBytes(mediaType, data)
	if ok, _ := repo.Exists(context.Background(), desc); ok {
		return desc
	}
	require.NoError(t, repo.Push(context.Background(), desc, bytes.NewReader(data)))
	return desc
}

// publish stores a release as an index with one manifest per platform and
// tags it. It returns the index descriptor.
func publish(t *testing.T, repo *fakeRepo, rel release) ocispec.Descriptor {
	t.Helper()
	files := rel.layer
	if files == nil {
		files = [][2]string{
			{BinaryName(rel.name), string(rel.binary)},
			{"manifest.json", string(rel.manifestJSON())},
		}
	}
	layer := push(t, repo, LayerMediaType, tarGz(t, files))
	empty := push(t, repo, "application/vnd.oci.empty.v1+json", []byte("{}"))
	platforms := rel.platforms
	if platforms == nil {
		platforms = []string{"linux/amd64", "darwin/arm64"}
	}
	index := ocispec.Index{
		MediaType:    ocispec.MediaTypeImageIndex,
		ArtifactType: ArtifactType,
	}
	index.SchemaVersion = 2
	for _, p := range platforms {
		os, arch := splitPlatform(p)
		m := ocispec.Manifest{
			MediaType:    ocispec.MediaTypeImageManifest,
			ArtifactType: ArtifactType,
			Config:       empty,
			Layers:       []ocispec.Descriptor{layer},
			Annotations:  map[string]string{"platform": p},
		}
		m.SchemaVersion = 2
		data, err := json.Marshal(m)
		require.NoError(t, err)
		md := push(t, repo, ocispec.MediaTypeImageManifest, data)
		md.ArtifactType = ArtifactType
		md.Platform = &ocispec.Platform{OS: os, Architecture: arch}
		index.Manifests = append(index.Manifests, md)
	}
	data, err := json.Marshal(index)
	require.NoError(t, err)
	desc := push(t, repo, ocispec.MediaTypeImageIndex, data)
	require.NoError(t, repo.Tag(context.Background(), desc, rel.version))
	repo.tags = append(repo.tags, rel.version)
	repo.indexes[desc.Digest] = desc
	return desc
}

func splitPlatform(p string) (string, string) {
	for i := range p {
		if p[i] == '/' {
			return p[:i], p[i+1:]
		}
	}
	return p, ""
}

// signer signs index digests with a virtual Sigstore and records the entity
// behind each referrer, which the Manager under test loads in place of a
// decoded bundle.
type signer struct {
	vs       *ca.VirtualSigstore
	entities map[digest.Digest]verify.SignedEntity
}

func newSigner(t *testing.T) *signer {
	t.Helper()
	vs, err := ca.NewVirtualSigstore()
	require.NoError(t, err)
	return &signer{vs: vs, entities: map[digest.Digest]verify.SignedEntity{}}
}

// sign attaches an attestation of attested, signed as subject, to index.
func (s *signer) sign(
	t *testing.T, repo *fakeRepo, index ocispec.Descriptor,
	subject string, attested digest.Digest,
) {
	t.Helper()
	statement, err := json.Marshal(map[string]any{
		"_type":         "https://in-toto.io/Statement/v1",
		"predicateType": "https://slsa.dev/provenance/v1",
		"subject": []map[string]any{{
			"name":   testRepository,
			"digest": map[string]string{"sha256": attested.Encoded()},
		}},
		"predicate": map[string]any{},
	})
	require.NoError(t, err)
	entity, err := s.vs.Attest(subject, GitHubActionsIssuer, statement)
	require.NoError(t, err)
	empty := push(t, repo, "application/vnd.oci.empty.v1+json", []byte("{}"))
	layer := push(t, repo, testBundleType, []byte(
		fmt.Sprintf(`{"for":%q,"subject":%q}`, attested, subject),
	))
	m := ocispec.Manifest{
		MediaType:    ocispec.MediaTypeImageManifest,
		ArtifactType: testBundleType,
		Config:       empty,
		Layers:       []ocispec.Descriptor{layer},
		Subject:      &index,
	}
	m.SchemaVersion = 2
	data, err := json.Marshal(m)
	require.NoError(t, err)
	// A registry lists referrers with their artifact type, and the in-memory
	// graph records the descriptor as pushed.
	desc := content.NewDescriptorFromBytes(ocispec.MediaTypeImageManifest, data)
	desc.ArtifactType = testBundleType
	require.NoError(t, repo.Push(context.Background(), desc, bytes.NewReader(data)))
	s.entities[desc.Digest] = entity
}

func (s *signer) signIndex(
	t *testing.T, repo *fakeRepo, index ocispec.Descriptor,
) {
	t.Helper()
	s.sign(t, repo, index, releaseSubject, index.Digest)
}

type harness struct {
	t      *testing.T
	dir    string
	repo   *fakeRepo
	signer *signer
	mgr    *Manager
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	dir := t.TempDir()
	repo := newFakeRepo()
	sg := newSigner(t)
	h := &harness{t: t, dir: dir, repo: repo, signer: sg}
	h.mgr = &Manager{
		Store:    Store{Dir: filepath.Join(dir, "plugins")},
		LockPath: filepath.Join(dir, "plugins", DefaultLockName),
		Connect: func(context.Context, string) (Repository, error) {
			return repo, nil
		},
		Platform: "linux/amd64",
		Trusted:  sg.vs,
		verifyOpts: []verify.VerifierOption{
			verify.WithTransparencyLog(1),
			verify.WithObserverTimestamps(1),
		},
		loadEntity: func(
			_ context.Context, _ Repository, r ocispec.Descriptor,
		) (verify.SignedEntity, error) {
			e, ok := sg.entities[r.Digest]
			if !ok {
				return nil, fmt.Errorf("no entity for %s", r.Digest)
			}
			return e, nil
		},
	}
	return h
}

func (h *harness) ref(tag string) string { return testRepository + ":" + tag }

// layerDigests lists the layer digests the index's platform manifests use.
func (h *harness) layerDigests(
	t *testing.T, index ocispec.Descriptor,
) []digest.Digest {
	t.Helper()
	var idx ocispec.Index
	require.NoError(t, fetchJSON(context.Background(), h.repo, index, &idx))
	var out []digest.Digest
	for _, md := range idx.Manifests {
		var m ocispec.Manifest
		require.NoError(t, fetchJSON(context.Background(), h.repo, md, &m))
		for _, l := range m.Layers {
			out = append(out, l.Digest)
		}
	}
	return out
}
