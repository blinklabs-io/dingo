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
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/sigstore/sigstore-go/pkg/bundle"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/verify"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry"
)

const bundleMediaPrefix = "application/vnd.dev.sigstore.bundle"

// Signer is the identity that signed a release.
type Signer struct {
	Subject string
	Issuer  string
}

func (s Signer) String() string {
	return fmt.Sprintf("%s (issuer %s)", s.Subject, s.Issuer)
}

// verifyOptions are the checks a bundle must pass beyond its signature: a
// signed certificate timestamp, a transparency log entry, and an observer
// timestamp inside the certificate's validity.
func verifyOptions() []verify.VerifierOption {
	return []verify.VerifierOption{
		verify.WithSignedCertificateTimestamps(1),
		verify.WithTransparencyLog(1),
		verify.WithObserverTimestamps(1),
	}
}

// verifyEntity checks that entity attests the sha256 digest and was signed by
// one of the identities.
func verifyEntity(
	trusted root.TrustedMaterial,
	entity verify.SignedEntity,
	digest string,
	identities []verify.CertificateIdentity,
	opts []verify.VerifierOption,
) (Signer, error) {
	h, err := digestHex(digest)
	if err != nil {
		return Signer{}, err
	}
	raw, err := hex.DecodeString(h)
	if err != nil {
		return Signer{}, fmt.Errorf("decode digest: %w", err)
	}
	verifier, err := verify.NewVerifier(trusted, opts...)
	if err != nil {
		return Signer{}, fmt.Errorf("create verifier: %w", err)
	}
	var errs []error
	for _, id := range identities {
		result, err := verifier.Verify(entity, verify.NewPolicy(
			verify.WithArtifactDigest("sha256", raw),
			verify.WithCertificateIdentity(id),
		))
		if err != nil {
			errs = append(errs, err)
			continue
		}
		var s Signer
		if result.Signature != nil && result.Signature.Certificate != nil {
			s.Subject = result.Signature.Certificate.SubjectAlternativeName
			s.Issuer = result.Signature.Certificate.Issuer
		}
		return s, nil
	}
	return Signer{}, errors.Join(errs...)
}

// signatureBundles lists the Sigstore bundles stored as referrers of desc.
func signatureBundles(
	ctx context.Context, repo Repository, desc ocispec.Descriptor,
) ([]ocispec.Descriptor, error) {
	var all []ocispec.Descriptor
	if lister, ok := repo.(registry.ReferrerLister); ok {
		err := lister.Referrers(ctx, desc, "", func(r []ocispec.Descriptor) error {
			all = append(all, r...)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("list referrers: %w", err)
		}
	} else {
		preds, err := repo.Predecessors(ctx, desc)
		if err != nil {
			return nil, fmt.Errorf("list referrers: %w", err)
		}
		all = preds
	}
	var out []ocispec.Descriptor
	for _, d := range all {
		if strings.HasPrefix(d.ArtifactType, bundleMediaPrefix) {
			out = append(out, d)
		}
	}
	return out, nil
}

// loadBundle reads the Sigstore bundle held in a referrer manifest.
func loadBundle(
	ctx context.Context, repo Repository, referrer ocispec.Descriptor,
) (verify.SignedEntity, error) {
	var m ocispec.Manifest
	if err := fetchJSON(ctx, repo, referrer, &m); err != nil {
		return nil, fmt.Errorf("read signature manifest: %w", err)
	}
	for _, layer := range m.Layers {
		if !strings.HasPrefix(layer.MediaType, bundleMediaPrefix) {
			continue
		}
		if layer.Size > maxDocumentBytes {
			return nil, fmt.Errorf("signature bundle is %d bytes", layer.Size)
		}
		data, err := content.FetchAll(ctx, repo, layer)
		if err != nil {
			return nil, fmt.Errorf("fetch signature bundle: %w", err)
		}
		b := &bundle.Bundle{}
		if err := b.UnmarshalJSON(data); err != nil {
			return nil, fmt.Errorf("decode signature bundle: %w", err)
		}
		return b, nil
	}
	return nil, errors.New("signature manifest has no bundle layer")
}

// verifyIndex accepts desc only if a bundle stored beside it attests its
// digest and was signed by a trusted identity. A release with no bundle, or
// only bundles that fail, is refused.
func (m *Manager) verifyIndex(
	ctx context.Context, repo Repository, desc ocispec.Descriptor,
) (Signer, error) {
	identities, err := m.Policy.certificateIdentities()
	if err != nil {
		return Signer{}, err
	}
	trusted, err := m.trustedMaterial()
	if err != nil {
		return Signer{}, err
	}
	referrers, err := signatureBundles(ctx, repo, desc)
	if err != nil {
		return Signer{}, err
	}
	if len(referrers) == 0 {
		return Signer{}, fmt.Errorf("%s has no signature", desc.Digest)
	}
	var errs []error
	for _, r := range referrers {
		load := m.loadEntity
		if load == nil {
			load = loadBundle
		}
		b, err := load(ctx, repo, r)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		opts := m.verifyOpts
		if opts == nil {
			opts = verifyOptions()
		}
		signer, err := verifyEntity(
			trusted, b, desc.Digest.String(), identities, opts,
		)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		return signer, nil
	}
	return Signer{}, fmt.Errorf(
		"no trusted signature for %s: %w", desc.Digest, errors.Join(errs...),
	)
}

func (m *Manager) trustedMaterial() (root.TrustedMaterial, error) {
	if m.Trusted != nil {
		return m.Trusted, nil
	}
	if path := m.Policy.TrustedRoot; path != "" {
		tr, err := root.NewTrustedRootFromPath(path)
		if err != nil {
			return nil, fmt.Errorf("load trusted root %s: %w", path, err)
		}
		return tr, nil
	}
	tr, err := root.FetchTrustedRoot()
	if err != nil {
		return nil, fmt.Errorf(
			"fetch Sigstore trusted root (set trustedRoot to use a local copy): %w",
			err,
		)
	}
	return tr, nil
}
