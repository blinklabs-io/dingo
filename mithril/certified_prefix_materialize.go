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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/blinklabs-io/dingo/database/immutable"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// ErrMaterializedCertifiedPrefixClosed is returned when a database is
// requested after its materialized prefix has been closed.
var ErrMaterializedCertifiedPrefixClosed = errors.New(
	"mithril: materialized certified immutable prefix is closed",
)

// MaterializedCertifiedImmutablePrefix owns a locally downloaded, verified
// immutable prefix and the directory handle through which it is read.
//
// ImmutableDB and ImmutableDBView return borrowed database views. The caller
// must keep this value open while using any view and must not close or mutate
// its files. Close invalidates every borrowed view and removes the owned
// directory; callers must arrange that no view is in use when Close begins.
type MaterializedCertifiedImmutablePrefix struct {
	mu sync.Mutex

	prefix *CertifiedImmutablePrefix
	db     *immutable.ImmutableDb
	root   *os.Root
	owned  *bootstrapDir

	closed   bool
	closeErr error
}

// MaterializeCertifiedImmutablePrefix reselects and authenticates the exact
// artifact named by cfg.PinnedDigest, re-verifies its complete digest list,
// and downloads precisely the closed prefix described by prefix. The returned
// value owns all local files and handles and must be closed.
//
// The supplied prefix is treated as an expected contract, not as authority:
// its artifact identity, merkle root, exact digest subset, and terminal point
// must all agree with the freshly authenticated artifact and downloaded bytes.
func MaterializeCertifiedImmutablePrefix(
	ctx context.Context,
	cfg BootstrapConfig,
	prefix *CertifiedImmutablePrefix,
) (ret *MaterializedCertifiedImmutablePrefix, retErr error) {
	if prefix == nil {
		return nil, errors.New(
			"materializing certified immutable prefix: nil prefix",
		)
	}
	// Take ownership of the expected contract before any network or worker
	// activity so a caller retaining its input cannot change the run in flight.
	prefix = cloneCertifiedImmutablePrefix(prefix)
	pinned := cfg.PinnedDigest
	if strings.TrimSpace(pinned) == "" || pinned != prefix.Artifact.Digest {
		return nil, fmt.Errorf(
			"materializing certified immutable prefix: config pin %q does not match prefix artifact %q",
			cfg.PinnedDigest,
			prefix.Artifact.Digest,
		)
	}

	bcfg, url, err := prepareFeedConfig(cfg)
	if err != nil {
		return nil, err
	}
	// prepareFeedConfig clears pins for the public moving-target feed. This is
	// the exact artifact path, so restore the already-matched required pin.
	bcfg.PinnedDigest = pinned
	client := newMithrilClient(url, bcfg.AllowInsecureHTTP)
	defer client.httpClient.CloseIdleConnections()
	artifact, err := selectVerifiedArtifact(ctx, bcfg, client)
	if err != nil {
		return nil, err
	}
	if err := certifiedPrefixMatchesArtifact(prefix, artifact); err != nil {
		return nil, err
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
	var root *os.Root
	defer func() {
		if retErr == nil {
			return
		}
		var cleanupErrs []error
		if root != nil {
			cleanupErrs = append(cleanupErrs, root.Close())
		}
		cleanupErrs = append(cleanupErrs, owned.cleanup())
		retErr = errors.Join(retErr, errors.Join(cleanupErrs...))
	}()

	digests, err := fetchVerifiedDigests(
		ctx, client, bcfg, artifact, downloadRoot,
	)
	if err != nil {
		return nil, err
	}
	expectedDigests, err := certifiedPrefixDigests(
		digests, prefix.LastImmutable,
	)
	if err != nil {
		return nil, err
	}
	if !maps.Equal(expectedDigests, prefix.Digests) {
		return nil, errors.New(
			"certified immutable prefix digest map does not match authenticated artifact",
		)
	}

	extractDir := filepath.Join(downloadRoot, "extract")
	feed, err := newVerifiedChunkFeed(ctx, ChunkFeedConfig{
		Bootstrap: bcfg,
		keep: &feedKeep{
			extractDir: extractDir,
			archiveDir: filepath.Join(downloadRoot, "archives"),
		},
		lastImmutable: &prefix.LastImmutable,
	}, bcfg, client, artifact, digests)
	if err != nil {
		return nil, err
	}
	feedErr := drainCertifiedPrefixFeed(ctx, feed)
	closeErr := feed.Close()
	if err := errors.Join(feedErr, closeErr); err != nil {
		return nil, err
	}

	_, root, err = openImmutableRoot(extractDir)
	if err != nil {
		return nil, err
	}
	db, err := immutable.NewFromRootVerified(
		root, maps.Clone(expectedDigests),
		immutable.ChunkName(prefix.LastImmutable),
	)
	if err != nil {
		return nil, fmt.Errorf("opening materialized certified prefix: %w", err)
	}
	if err := certifiedPrefixTipMatches(db, prefix.Tip); err != nil {
		return nil, err
	}

	ret = &MaterializedCertifiedImmutablePrefix{
		prefix: cloneCertifiedImmutablePrefix(prefix),
		db:     db,
		root:   root,
		owned:  owned,
	}
	return ret, nil
}

func drainCertifiedPrefixFeed(ctx context.Context, feed *ChunkFeed) error {
	for {
		_, err := feed.Next(ctx)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func certifiedPrefixMatchesArtifact(
	prefix *CertifiedImmutablePrefix,
	artifact *CardanoDatabaseSnapshot,
) error {
	selected := SelectedArtifact{
		Backend:         BackendV2,
		Network:         artifact.Network,
		Digest:          artifact.Hash,
		Beacon:          artifact.Beacon,
		CertificateHash: artifact.CertificateHash,
	}
	if prefix.Artifact != selected {
		return fmt.Errorf(
			"certified immutable prefix artifact identity does not match authenticated artifact: expected %+v, authenticated %+v",
			prefix.Artifact,
			selected,
		)
	}
	if prefix.MerkleRoot != artifact.MerkleRoot {
		return fmt.Errorf(
			"certified immutable prefix merkle root %q does not match authenticated root %q",
			prefix.MerkleRoot,
			artifact.MerkleRoot,
		)
	}
	if prefix.LastImmutable > artifact.Beacon.ImmutableFileNumber {
		return fmt.Errorf(
			"certified immutable prefix boundary %05d exceeds artifact target %05d",
			prefix.LastImmutable,
			artifact.Beacon.ImmutableFileNumber,
		)
	}
	return nil
}

func certifiedPrefixTipMatches(
	db *immutable.ImmutableDb,
	expected ocommon.Point,
) error {
	tip, err := db.GetTip()
	if err != nil {
		return fmt.Errorf("reading materialized certified prefix tip: %w", err)
	}
	if tip == nil || !certifiedPrefixPointsEqual(*tip, expected) {
		return fmt.Errorf(
			"materialized certified prefix terminal point does not match expected point at slot %d",
			expected.Slot,
		)
	}
	return nil
}

func certifiedPrefixPointsEqual(a, b ocommon.Point) bool {
	return a.Slot == b.Slot && bytes.Equal(a.Hash, b.Hash)
}

func cloneCertifiedImmutablePrefix(
	prefix *CertifiedImmutablePrefix,
) *CertifiedImmutablePrefix {
	clone := *prefix
	clone.Tip.Hash = append([]byte(nil), prefix.Tip.Hash...)
	clone.Digests = maps.Clone(prefix.Digests)
	return &clone
}

// ImmutableDB returns the verified database view for the complete materialized
// prefix. The returned pointer is borrowed and remains valid only until Close.
func (m *MaterializedCertifiedImmutablePrefix) ImmutableDB() (
	*immutable.ImmutableDb,
	error,
) {
	if m == nil {
		return nil, ErrMaterializedCertifiedPrefixClosed
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.db == nil || m.root == nil {
		return nil, ErrMaterializedCertifiedPrefixClosed
	}
	return m.db, nil
}

// ImmutableDBView returns a verified database view bounded to prefix. The view
// is admitted only when it names the same authenticated artifact, is no larger
// than the materialized prefix, carries exactly the authenticated digest
// subset for its boundary, and its terminal point matches the downloaded data.
// The returned pointer is borrowed and remains valid only until Close.
func (m *MaterializedCertifiedImmutablePrefix) ImmutableDBView(
	prefix *CertifiedImmutablePrefix,
) (*immutable.ImmutableDb, error) {
	if prefix == nil {
		return nil, errors.New(
			"opening certified immutable prefix view: nil prefix",
		)
	}
	if m == nil {
		return nil, ErrMaterializedCertifiedPrefixClosed
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.prefix == nil || m.root == nil {
		return nil, ErrMaterializedCertifiedPrefixClosed
	}
	view, _, err := m.verifiedImmutableDBViewLocked(prefix)
	return view, err
}

func (m *MaterializedCertifiedImmutablePrefix) verifiedImmutableDBViewLocked(
	prefix *CertifiedImmutablePrefix,
) (*immutable.ImmutableDb, map[string]string, error) {
	if prefix.Artifact != m.prefix.Artifact ||
		prefix.MerkleRoot != m.prefix.MerkleRoot {
		return nil, nil, errors.New(
			"certified immutable prefix view has a different artifact identity",
		)
	}
	if prefix.LastImmutable > m.prefix.LastImmutable {
		return nil, nil, fmt.Errorf(
			"certified immutable prefix view boundary %05d exceeds materialized boundary %05d",
			prefix.LastImmutable,
			m.prefix.LastImmutable,
		)
	}
	expectedDigests, err := certifiedPrefixDigests(
		m.prefix.Digests, prefix.LastImmutable,
	)
	if err != nil {
		return nil, nil, err
	}
	if !maps.Equal(expectedDigests, prefix.Digests) {
		return nil, nil, errors.New(
			"certified immutable prefix view digest map is not the exact authenticated subset",
		)
	}
	view, err := immutable.NewFromRootVerified(
		m.root, maps.Clone(expectedDigests),
		immutable.ChunkName(prefix.LastImmutable),
	)
	if err != nil {
		return nil, nil, err
	}
	if err := certifiedPrefixTipMatches(view, prefix.Tip); err != nil {
		return nil, nil, err
	}
	return view, expectedDigests, nil
}

// Close invalidates every borrowed database view, closes the retained
// directory handle, and removes the materialized files. It is idempotent.
func (m *MaterializedCertifiedImmutablePrefix) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return m.closeErr
	}
	m.closed = true
	var errs []error
	if m.root != nil {
		errs = append(errs, m.root.Close())
		m.root = nil
	}
	errs = append(errs, m.owned.cleanup())
	m.closeErr = errors.Join(errs...)
	return m.closeErr
}
