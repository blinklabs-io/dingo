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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

type certifiedPrefixCopyConfig struct {
	afterFile          func(string) error
	beforePublish      func() error
	afterPublish       func() error
	afterPublishedFile func(string) error
	cleanupStaging     func(*bootstrapDir) error
}

// CopyVerifiedPrefix copies the exact immutable trio set described by prefix
// into destination/immutable. Prefix must be a verified view of this
// materialization. Destination may be absent or an existing empty directory;
// its parent must already exist, and it must not be a symlink or overlap the
// materialization's owned directory. A nonempty destination is left unchanged.
//
// Files are copied into a private sibling staging directory, checked against
// the authenticated digest map, atomically published where the platform
// permits, and checked again through the published directory handle. Errors
// before publication remove staging. Errors after publication remove the
// output only while it retains the captured identity, so cleanup never removes
// a substituted destination. On success the caller owns destination and must
// remove it when no longer needed. The source remains owned by the
// materialization and usable; Close waits for a copy in progress and
// invalidates later copy requests.
func (m *MaterializedCertifiedImmutablePrefix) CopyVerifiedPrefix(
	ctx context.Context,
	destination string,
	prefix *CertifiedImmutablePrefix,
) error {
	return m.copyVerifiedPrefix(
		ctx, destination, prefix, certifiedPrefixCopyConfig{},
	)
}

func (m *MaterializedCertifiedImmutablePrefix) copyVerifiedPrefix(
	ctx context.Context,
	destination string,
	prefix *CertifiedImmutablePrefix,
	cfg certifiedPrefixCopyConfig,
) (retErr error) {
	if prefix == nil {
		return errors.New("copying certified immutable prefix: nil prefix")
	}
	if ctx == nil {
		return errors.New("copying certified immutable prefix: nil context")
	}
	if m == nil {
		return ErrMaterializedCertifiedPrefixClosed
	}
	prefix = cloneCertifiedImmutablePrefix(prefix)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.prefix == nil || m.root == nil || m.owned == nil ||
		m.owned.parent == nil || m.owned.info == nil || m.owned.path == "" {
		return ErrMaterializedCertifiedPrefixClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, digests, err := m.verifiedImmutableDBViewLocked(prefix)
	if err != nil {
		return err
	}

	cleanDestination, err := m.copyDestinationLocked(destination)
	if err != nil {
		return err
	}
	root, publish, cleanup, err := prepareExtractDestination(
		cleanDestination,
		extractConfig{cleanupStaging: cfg.cleanupStaging},
	)
	if err != nil {
		return fmt.Errorf("preparing certified prefix destination: %w", err)
	}
	published := false
	var publishedInfo os.FileInfo
	var publishedRoot *publishedCertifiedPrefix
	defer func() {
		retErr = errors.Join(retErr, cleanup())
		if retErr != nil && published {
			if publishedRoot != nil {
				retErr = errors.Join(retErr, publishedRoot.cleanup())
				publishedRoot = nil
			} else {
				retErr = errors.Join(
					retErr,
					cleanupPublishedCertifiedPrefix(
						cleanDestination, publishedInfo,
					),
				)
			}
		}
	}()

	if err := root.Mkdir("immutable", extractDirMode); err != nil {
		return fmt.Errorf(
			"creating certified prefix immutable directory: %w",
			err,
		)
	}
	immutableRoot, err := openVerifiedRoot(root, "immutable")
	if err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(digests)) {
		if err := copyCertifiedPrefixFile(
			ctx, m.root, immutableRoot, name, digests[name],
		); err != nil {
			_ = immutableRoot.Close()
			return err
		}
		if cfg.afterFile != nil {
			if err := cfg.afterFile(name); err != nil {
				_ = immutableRoot.Close()
				return err
			}
		}
	}
	if err := verifyCertifiedPrefixFiles(ctx, immutableRoot, digests); err != nil {
		_ = immutableRoot.Close()
		return fmt.Errorf("verifying staged certified prefix: %w", err)
	}
	if err := immutableRoot.Close(); err != nil {
		return err
	}
	publishedInfo, err = root.Stat(".")
	if err != nil {
		return err
	}
	if cfg.beforePublish != nil {
		if err := cfg.beforePublish(); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := publish(); err != nil {
		return fmt.Errorf("publishing certified prefix: %w", err)
	}
	published = true
	if cfg.afterPublish != nil {
		if err := cfg.afterPublish(); err != nil {
			return err
		}
	}

	publishedRoot, err = openPublishedCertifiedPrefix(
		cleanDestination, publishedInfo,
	)
	if err != nil {
		return err
	}
	verifyErr := verifyPublishedCertifiedPrefix(
		ctx, publishedRoot, digests, cfg.afterPublishedFile,
	)
	if verifyErr != nil {
		return fmt.Errorf("verifying published certified prefix: %w", verifyErr)
	}
	if err := publishedRoot.close(); err != nil {
		publishedRoot = nil
		return fmt.Errorf("closing published certified prefix: %w", err)
	}
	publishedRoot = nil
	return nil
}

func (m *MaterializedCertifiedImmutablePrefix) copyDestinationLocked(
	destination string,
) (string, error) {
	if strings.TrimSpace(destination) == "" {
		return "", errors.New("certified prefix destination is empty")
	}
	abs, err := filepath.Abs(destination)
	if err != nil {
		return "", fmt.Errorf("resolving certified prefix destination: %w", err)
	}
	abs = filepath.Clean(abs)
	parent := filepath.Dir(abs)
	if parent == abs || filepath.Base(abs) == "." {
		return "", fmt.Errorf(
			"certified prefix destination %q is a filesystem root",
			destination,
		)
	}
	canonicalParent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return "", fmt.Errorf(
			"resolving certified prefix destination parent %q: %w",
			parent, err,
		)
	}
	cleanDestination := filepath.Join(
		filepath.Clean(canonicalParent), filepath.Base(abs),
	)

	named, err := m.owned.parent.Lstat(m.owned.name)
	if err != nil || named.Mode()&os.ModeSymlink != 0 ||
		!named.IsDir() || !os.SameFile(named, m.owned.info) {
		return "", errors.Join(
			fmt.Errorf(
				"%w: materialized certified prefix directory changed",
				errBootstrapCleanupIdentity,
			),
			err,
		)
	}
	source, err := filepath.EvalSymlinks(m.owned.path)
	if err != nil {
		return "", fmt.Errorf(
			"resolving materialized certified prefix: %w",
			err,
		)
	}
	if pathsOverlap(filepath.Clean(source), cleanDestination) {
		return "", fmt.Errorf(
			"certified prefix destination %q overlaps materialized source %q",
			cleanDestination, source,
		)
	}
	return cleanDestination, nil
}

func pathsOverlap(a, b string) bool {
	return pathContains(a, b) || pathContains(b, a)
}

func pathContains(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	return rel == "." ||
		(rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)))
}

func copyCertifiedPrefixFile(
	ctx context.Context,
	sourceRoot, destinationRoot *os.Root,
	name, expected string,
) (retErr error) {
	source, err := openVerifiedRegularFile(sourceRoot, name)
	if err != nil {
		return fmt.Errorf("opening certified prefix source %s: %w", name, err)
	}
	defer func() { retErr = errors.Join(retErr, source.Close()) }()
	destination, err := destinationRoot.OpenFile(
		name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		return fmt.Errorf(
			"creating certified prefix destination %s: %w",
			name,
			err,
		)
	}
	hasher := sha256.New()
	_, copyErr := io.CopyBuffer(
		io.MultiWriter(destination, hasher),
		&contextReader{ctx: ctx, r: source},
		make([]byte, 128*1024),
	)
	closeErr := destination.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		return fmt.Errorf("copying certified prefix file %s: %w", name, err)
	}
	observed := hex.EncodeToString(hasher.Sum(nil))
	if observed != expected {
		return &DigestMismatchError{
			FileName: name,
			Expected: expected,
			Observed: observed,
		}
	}
	return nil
}

func openVerifiedRegularFile(root *os.Root, name string) (*os.File, error) {
	named, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if named.Mode()&os.ModeSymlink != 0 || !named.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", name)
	}
	file, err := root.OpenFile(name, os.O_RDONLY|openNoFollowFlag, 0)
	if err != nil {
		return nil, err
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(named, opened) {
		_ = file.Close()
		return nil, errors.Join(
			fmt.Errorf("certified prefix file %s changed while opening", name),
			err,
		)
	}
	if err := certifiedPrefixFileOwned(file, opened); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf(
			"certified prefix file %s is not exclusively owned: %w",
			name,
			err,
		)
	}
	return file, nil
}

func verifyCertifiedPrefixFiles(
	ctx context.Context,
	root *os.Root,
	digests map[string]string,
) error {
	return verifyCertifiedPrefixFilesWithHook(ctx, root, digests, nil)
}

func verifyCertifiedPrefixFilesWithHook(
	ctx context.Context,
	root *os.Root,
	digests map[string]string,
	afterFile func(string) error,
) error {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	if len(entries) != len(digests) {
		return fmt.Errorf(
			"certified prefix contains %d files, expected %d",
			len(entries), len(digests),
		)
	}
	for _, entry := range entries {
		if _, ok := digests[entry.Name()]; !ok {
			return fmt.Errorf(
				"unexpected certified prefix file %s",
				entry.Name(),
			)
		}
		if entry.Type()&os.ModeSymlink != 0 || !entry.Type().IsRegular() {
			return fmt.Errorf(
				"certified prefix file %s is not regular",
				entry.Name(),
			)
		}
	}
	identities := make(map[string]os.FileInfo, len(digests))
	for _, name := range slices.Sorted(maps.Keys(digests)) {
		observed, identity, err := digestRegularFile(ctx, root, name)
		if err != nil {
			return err
		}
		if observed != digests[name] {
			return &DigestMismatchError{
				FileName: name,
				Expected: digests[name],
				Observed: observed,
			}
		}
		identities[name] = identity
		if afterFile != nil {
			if err := afterFile(name); err != nil {
				return err
			}
		}
	}
	// Reopen and rehash every pathname after the first pass. Comparing the
	// opened identity with the identity that supplied the authenticated bytes
	// rejects a same-name replacement, while the second digest and ownership
	// checks reject in-place mutation and aliases added after the first hash.
	for _, name := range slices.Sorted(maps.Keys(digests)) {
		observed, identity, err := digestRegularFile(ctx, root, name)
		if err != nil {
			return err
		}
		if !os.SameFile(identity, identities[name]) {
			return fmt.Errorf(
				"certified prefix file %s changed after verification",
				name,
			)
		}
		if observed != digests[name] {
			return &DigestMismatchError{
				FileName: name,
				Expected: digests[name],
				Observed: observed,
			}
		}
	}
	return nil
}

func digestRegularFile(
	ctx context.Context,
	root *os.Root,
	name string,
) (digest string, identity os.FileInfo, retErr error) {
	file, err := openVerifiedRegularFile(root, name)
	if err != nil {
		return "", nil, err
	}
	defer func() { retErr = errors.Join(retErr, file.Close()) }()
	identity, err = file.Stat()
	if err != nil {
		return "", nil, err
	}
	hasher := sha256.New()
	if _, err := io.CopyBuffer(
		hasher,
		&contextReader{ctx: ctx, r: file},
		make([]byte, 128*1024),
	); err != nil {
		return "", nil, err
	}
	opened, err := file.Stat()
	if err != nil {
		return "", nil, err
	}
	if err := certifiedPrefixFileOwned(file, opened); err != nil {
		return "", nil, fmt.Errorf(
			"certified prefix file %s is not exclusively owned: %w",
			name,
			err,
		)
	}
	named, err := root.Lstat(name)
	if err != nil || named.Mode()&os.ModeSymlink != 0 ||
		!named.Mode().IsRegular() || !os.SameFile(identity, opened) ||
		!os.SameFile(identity, named) {
		return "", nil, errors.Join(
			fmt.Errorf("certified prefix file %s changed while hashing", name),
			err,
		)
	}
	return hex.EncodeToString(hasher.Sum(nil)), identity, nil
}

func verifyPublishedCertifiedPrefix(
	ctx context.Context,
	published *publishedCertifiedPrefix,
	digests map[string]string,
	afterFile func(string) error,
) error {
	root := published.root
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	if len(entries) != 1 || entries[0].Name() != "immutable" ||
		!entries[0].IsDir() || entries[0].Type()&os.ModeSymlink != 0 {
		return errors.New(
			"published certified prefix does not contain exactly one immutable directory",
		)
	}
	immutableRoot, err := openVerifiedRoot(root, "immutable")
	if err != nil {
		return err
	}
	immutableInfo, err := immutableRoot.Stat(".")
	if err != nil {
		_ = immutableRoot.Close()
		return err
	}
	verifyErr := verifyCertifiedPrefixFilesWithHook(
		ctx, immutableRoot, digests, afterFile,
	)
	closeErr := immutableRoot.Close()
	if err := errors.Join(verifyErr, closeErr); err != nil {
		return err
	}
	return published.reverifyIdentity(immutableInfo)
}

type publishedCertifiedPrefix struct {
	parent *os.Root
	root   *os.Root
	info   os.FileInfo
	name   string
	path   string
}

func openPublishedCertifiedPrefix(
	destination string,
	expected os.FileInfo,
) (*publishedCertifiedPrefix, error) {
	if expected == nil {
		return nil, errors.New(
			"published certified prefix has no retained identity",
		)
	}
	parent, err := os.OpenRoot(filepath.Dir(destination))
	if err != nil {
		return nil, err
	}
	name := filepath.Base(destination)
	named, err := parent.Lstat(name)
	if err != nil || named.Mode()&os.ModeSymlink != 0 ||
		!named.IsDir() || !os.SameFile(named, expected) {
		_ = parent.Close()
		return nil, errors.Join(
			errors.New("published certified prefix destination changed"), err,
		)
	}
	root, err := parent.OpenRoot(name)
	if err != nil {
		_ = parent.Close()
		return nil, err
	}
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(opened, expected) {
		_ = root.Close()
		closeErr := parent.Close()
		return nil, errors.Join(
			errors.New("published certified prefix destination changed"),
			err,
			closeErr,
		)
	}
	return &publishedCertifiedPrefix{
		parent: parent,
		root:   root,
		info:   expected,
		name:   name,
		path:   destination,
	}, nil
}

func (p *publishedCertifiedPrefix) reverifyIdentity(
	immutableExpected os.FileInfo,
) (retErr error) {
	if p == nil || p.parent == nil || p.root == nil || p.info == nil ||
		immutableExpected == nil {
		return errors.New("published certified prefix has no retained identity")
	}
	named, err := p.parent.Lstat(p.name)
	if err != nil || named.Mode()&os.ModeSymlink != 0 || !named.IsDir() ||
		!os.SameFile(named, p.info) {
		return errors.Join(
			errors.New("published certified prefix destination changed"), err,
		)
	}
	reopened, err := p.parent.OpenRoot(p.name)
	if err != nil {
		return fmt.Errorf("reopening published certified prefix: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, reopened.Close()) }()
	reopenedInfo, err := reopened.Stat(".")
	if err != nil || !os.SameFile(reopenedInfo, p.info) {
		return errors.Join(
			errors.New("published certified prefix destination changed"), err,
		)
	}
	immutableNamed, err := reopened.Lstat("immutable")
	if err != nil || immutableNamed.Mode()&os.ModeSymlink != 0 ||
		!immutableNamed.IsDir() || !os.SameFile(immutableNamed, immutableExpected) {
		return errors.Join(
			errors.New(
				"published certified prefix immutable directory changed",
			),
			err,
		)
	}
	immutableRoot, err := reopened.OpenRoot("immutable")
	if err != nil {
		return fmt.Errorf("reopening published immutable directory: %w", err)
	}
	immutableOpened, statErr := immutableRoot.Stat(".")
	immutableCloseErr := immutableRoot.Close()
	if statErr != nil || immutableCloseErr != nil ||
		!os.SameFile(immutableOpened, immutableExpected) {
		return errors.Join(
			errors.New(
				"published certified prefix immutable directory changed",
			),
			statErr,
			immutableCloseErr,
		)
	}
	return nil
}

func (p *publishedCertifiedPrefix) close() error {
	if p == nil {
		return nil
	}
	var rootErr, parentErr error
	if p.root != nil {
		rootErr = p.root.Close()
		p.root = nil
	}
	if p.parent != nil {
		parentErr = p.parent.Close()
		p.parent = nil
	}
	return errors.Join(rootErr, parentErr)
}

func (p *publishedCertifiedPrefix) cleanup() error {
	if p == nil || p.parent == nil || p.root == nil || p.info == nil {
		return errors.New("published certified prefix has no retained identity")
	}
	cleanupErr := cleanupRetainedDir(
		p.parent, &p.root, p.info, p.name, p.path,
	)
	parentErr := p.parent.Close()
	p.parent = nil
	return errors.Join(cleanupErr, parentErr)
}

func cleanupPublishedCertifiedPrefix(
	destination string,
	expected os.FileInfo,
) error {
	if expected == nil {
		return errors.New("published certified prefix has no retained identity")
	}
	parent, err := os.OpenRoot(filepath.Dir(destination))
	if err != nil {
		return err
	}
	name := filepath.Base(destination)
	named, err := parent.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return parent.Close()
	}
	if err != nil || named.Mode()&os.ModeSymlink != 0 ||
		!named.IsDir() || !os.SameFile(named, expected) {
		return errors.Join(
			errors.New("published certified prefix destination changed"),
			err,
			parent.Close(),
		)
	}
	root, err := parent.OpenRoot(name)
	if err != nil {
		return errors.Join(err, parent.Close())
	}
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(opened, expected) {
		return errors.Join(err, root.Close(), parent.Close())
	}
	return errors.Join(
		cleanupRetainedDir(
			parent, &root, opened, name, destination,
		),
		parent.Close(),
	)
}
