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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/plugin"
)

// Store is the plugin directory: <dir>/<name>/<digest-hex>/ holds one
// installed release, with the executable and manifest.json.
type Store struct {
	Dir string
}

func sum(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func digestHex(digest string) (string, error) {
	if !digestRE.MatchString(digest) {
		return "", fmt.Errorf("digest %q is not sha256:<64 hex>", digest)
	}
	return strings.TrimPrefix(digest, "sha256:"), nil
}

// Path is the directory a release is installed in.
func (s Store) Path(name, digest string) (string, error) {
	if err := ValidateName(name); err != nil {
		return "", err
	}
	h, err := digestHex(digest)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.Dir, name, h), nil
}

// put writes a release into the store. The files are written to a temporary
// directory first and moved into place, so an interrupted install never
// leaves a directory that looks complete. An existing directory for the same
// digest is replaced, which repairs a damaged install. The replaced directory
// is kept until the caller commits, so a failure after put can restore it.
func (s Store) put(name, digest string, files layerFiles) (*placed, error) {
	final, err := s.Path(name, digest)
	if err != nil {
		return nil, err
	}
	parent := filepath.Dir(final)
	if err := os.MkdirAll(parent, 0o755); err != nil { //nolint:gosec // plugin directories are not secret
		return nil, fmt.Errorf("create plugin directory: %w", err)
	}
	tmp, err := os.MkdirTemp(parent, ".install-*")
	if err != nil {
		return nil, fmt.Errorf("create install directory: %w", err)
	}
	defer os.RemoveAll(tmp)                      //nolint:errcheck // gone after the rename
	if err := os.Chmod(tmp, 0o755); err != nil { //nolint:gosec // see above
		return nil, fmt.Errorf("chmod install directory: %w", err)
	}
	//nolint:gosec // an executable
	if err := os.WriteFile(
		filepath.Join(tmp, BinaryName(name)), files.binary, 0o755,
	); err != nil {
		return nil, fmt.Errorf("write plugin executable: %w", err)
	}
	//nolint:gosec // not secret
	if err := os.WriteFile(
		filepath.Join(tmp, "manifest.json"), files.manifest, 0o644,
	); err != nil {
		return nil, fmt.Errorf("write plugin manifest: %w", err)
	}
	p := &placed{final: final}
	if _, err := os.Lstat(final); err == nil {
		p.backup = tmp + ".previous"
		if err := os.Rename(final, p.backup); err != nil {
			return nil, fmt.Errorf("replace installed plugin: %w", err)
		}
	}
	if err := os.Rename(tmp, final); err != nil {
		p.Rollback()
		return nil, fmt.Errorf("install plugin: %w", err)
	}
	return p, nil
}

// placed is a release put into the store that the lock does not yet name.
type placed struct {
	final  string
	backup string
}

// Rollback removes the new release and restores the one it replaced.
func (p *placed) Rollback() {
	_ = os.RemoveAll(p.final)
	if p.backup != "" {
		_ = os.Rename(p.backup, p.final)
	}
}

// Commit discards the replaced release.
func (p *placed) Commit() {
	if p.backup != "" {
		_ = os.RemoveAll(p.backup)
	}
}

// Prune removes every installed release of name except keep, and reports the
// ones it removed.
func (s Store) Prune(name, keepDigest string) ([]string, error) {
	keep, err := digestHex(keepDigest)
	if err != nil {
		return nil, err
	}
	releases, err := s.releases(name)
	if err != nil {
		return nil, err
	}
	var removed []string
	for _, h := range releases {
		if h == keep {
			continue
		}
		if err := os.RemoveAll(filepath.Join(s.Dir, name, h)); err != nil {
			return removed, fmt.Errorf("remove old release: %w", err)
		}
		removed = append(removed, "sha256:"+h)
	}
	return removed, nil
}

// releases lists the digest directories of one plugin.
func (s Store) releases(name string) ([]string, error) {
	if err := ValidateName(name); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(s.Dir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read plugin directory: %w", err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() && hexRE.MatchString(e.Name()) {
			out = append(out, e.Name())
		}
	}
	slices.Sort(out)
	return out, nil
}

// Remove deletes everything installed for name.
func (s Store) Remove(name string) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(s.Dir, name)); err != nil {
		return fmt.Errorf("remove plugin: %w", err)
	}
	return nil
}

// Names lists the plugin directories present in the store.
func (s Store) Names() ([]string, error) {
	entries, err := os.ReadDir(s.Dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read plugin directory: %w", err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() && ValidateName(e.Name()) == nil {
			out = append(out, e.Name())
		}
	}
	slices.Sort(out)
	return out, nil
}

// Launch is what the host needs to start a locked plugin.
type Launch struct {
	Name    string
	Digest  string
	Version string
	// Command is the verified executable.
	Command string
	// Permissions are the granted permissions, to be passed as the plugin's
	// ExternalConfig.Permissions.
	Permissions plugin.Permissions
}

// Check compares the files on disk with the lock entry and returns the
// verified executable path. It fails when the release directory is missing,
// a file is not a regular file, a hash differs, or the files could be
// replaced by another user.
func (s Store) Check(name string, entry LockEntry) (string, error) {
	dir, err := s.Path(name, entry.Digest)
	if err != nil {
		return "", err
	}
	// Another user who can write any directory above the release could
	// rename the verified tree away and put a different executable at the
	// same path, so the whole chain to the root is checked.
	if err := checkDirChain(dir); err != nil {
		return "", err
	}
	bin := filepath.Join(dir, BinaryName(name))
	if err := checkFile(bin, entry.Binary); err != nil {
		return "", fmt.Errorf("plugin %q executable: %w", name, err)
	}
	if err := checkFile(filepath.Join(dir, "manifest.json"), entry.Manifest); err != nil {
		return "", fmt.Errorf("plugin %q manifest: %w", name, err)
	}
	abs, err := filepath.Abs(bin)
	if err != nil {
		return "", fmt.Errorf("resolve plugin path: %w", err)
	}
	return abs, nil
}

// Resolve returns the launch settings for a plugin that plugins.lock pins,
// after Check passes. A plugin the lock does not name is refused.
func (s Store) Resolve(lock *Lock, name string) (Launch, error) {
	entry, ok := lock.Plugins[name]
	if !ok {
		return Launch{}, fmt.Errorf(
			"plugin %q is not in the plugin lock; install it with `dingo plugin install`",
			name,
		)
	}
	cmd, err := s.Check(name, entry)
	if err != nil {
		return Launch{}, fmt.Errorf(
			"plugin %q does not match the plugin lock: %w", name, err,
		)
	}
	return Launch{
		Name:        name,
		Digest:      entry.Digest,
		Version:     entry.Version,
		Command:     cmd,
		Permissions: entry.Permissions.Permissions(),
	}, nil
}

func checkFile(path, wantHex string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", filepath.Base(path))
	}
	if err := checkNotWritableByOthers(path); err != nil {
		return err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if got := sum(data); got != wantHex {
		return fmt.Errorf(
			"%s has sha256 %s, the lock pins %s",
			filepath.Base(path), got, wantHex,
		)
	}
	return nil
}

// checkNotWritableByOthers refuses a path that a group or other user can
// write: the hash is checked first and the file executed later, so a path
// someone else can write would leave a window to swap it. Windows has no such
// mode bits.
func checkNotWritableByOthers(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf(
			"%s is writable by group or others (mode %o)",
			path, info.Mode().Perm(),
		)
	}
	return nil
}
