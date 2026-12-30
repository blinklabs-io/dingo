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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"github.com/blinklabs-io/dingo/plugin"
)

// LockVersion is the plugins.lock format this package reads and writes.
const LockVersion = 1

// DefaultLockName is the lock file's name inside the plugin directory.
const DefaultLockName = "plugins.lock"

var (
	digestRE = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	hexRE    = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// LockEntry pins one installed plugin.
type LockEntry struct {
	// Reference is the repository the plugin came from, without a tag.
	Reference string `json:"reference"`
	// Version is the release the digest was installed from.
	Version string `json:"version"`
	// Digest is the digest of the signed image index.
	Digest string `json:"digest"`
	// Platform is the os/arch whose layer was installed.
	Platform string `json:"platform"`
	// Binary and Manifest are the hex SHA-256 of the installed files. The
	// index digest does not cover the unpacked files, so these are what the
	// node compares against the disk before it starts the plugin.
	Binary   string `json:"binary"`
	Manifest string `json:"manifest"`
	// Permissions are the permissions the operator granted. They can only
	// narrow what the plugin's own manifest declares.
	Permissions Grant `json:"permissions"`
}

// Grant is the permissions recorded in the lock. Unlike plugin.Permissions it
// always writes every list, because the host reads a missing list as "keep
// what the manifest declares" and an empty one as "none": a grant narrowed to
// nothing must not widen when the lock is read back.
type Grant struct {
	FilesystemRead  []string `json:"filesystemRead"`
	FilesystemWrite []string `json:"filesystemWrite"`
	NetworkConnect  []string `json:"networkConnect"`
	NetworkListen   []string `json:"networkListen"`
	Exec            []string `json:"exec"`
	MaxMemoryBytes  uint64   `json:"maxMemoryBytes"`
	MaxOpenFiles    uint32   `json:"maxOpenFiles"`
}

func nonNil(s []string) []string {
	return append([]string{}, s...)
}

// GrantOf records p as a grant, with every list present.
func GrantOf(p plugin.Permissions) Grant {
	return Grant{
		FilesystemRead:  nonNil(p.FilesystemRead),
		FilesystemWrite: nonNil(p.FilesystemWrite),
		NetworkConnect:  nonNil(p.NetworkConnect),
		NetworkListen:   nonNil(p.NetworkListen),
		Exec:            nonNil(p.Exec),
		MaxMemoryBytes:  p.MaxMemoryBytes,
		MaxOpenFiles:    p.MaxOpenFiles,
	}
}

// Permissions converts the grant to the form ExternalConfig.Permissions takes.
// Every list is non-nil, so none falls back to the manifest's.
func (g Grant) Permissions() plugin.Permissions {
	return plugin.Permissions{
		FilesystemRead:  nonNil(g.FilesystemRead),
		FilesystemWrite: nonNil(g.FilesystemWrite),
		NetworkConnect:  nonNil(g.NetworkConnect),
		NetworkListen:   nonNil(g.NetworkListen),
		Exec:            nonNil(g.Exec),
		MaxMemoryBytes:  g.MaxMemoryBytes,
		MaxOpenFiles:    g.MaxOpenFiles,
	}
}

func (e LockEntry) validate() error {
	switch {
	case e.Reference == "":
		return errors.New("no reference")
	case !digestRE.MatchString(e.Digest):
		return fmt.Errorf("digest %q is not sha256:<64 hex>", e.Digest)
	case !hexRE.MatchString(e.Binary):
		return errors.New("binary hash is not 64 hex digits")
	case !hexRE.MatchString(e.Manifest):
		return errors.New("manifest hash is not 64 hex digits")
	}
	return nil
}

// Lock is the contents of plugins.lock.
type Lock struct {
	Version int                  `json:"version"`
	Plugins map[string]LockEntry `json:"plugins"`
}

// NewLock returns an empty lock.
func NewLock() *Lock {
	return &Lock{Version: LockVersion, Plugins: map[string]LockEntry{}}
}

// LoadLock reads a lock file. A missing file is an empty lock; any other
// problem, including an unknown field or a malformed entry, is an error, so a
// damaged lock never reads as permission to run something.
func LoadLock(path string) (*Lock, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return NewLock(), nil
	}
	if err != nil {
		return nil, fmt.Errorf("read plugin lock: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	lock := NewLock()
	lock.Version = 0
	if err := dec.Decode(lock); err != nil {
		return nil, fmt.Errorf("decode plugin lock %s: %w", path, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("plugin lock %s has content after the lock document", path)
	}
	if lock.Version != LockVersion {
		return nil, fmt.Errorf(
			"plugin lock %s has version %d, want %d",
			path, lock.Version, LockVersion,
		)
	}
	if lock.Plugins == nil {
		lock.Plugins = map[string]LockEntry{}
	}
	for name, entry := range lock.Plugins {
		if err := ValidateName(name); err != nil {
			return nil, fmt.Errorf("plugin lock %s: %w", path, err)
		}
		if err := entry.validate(); err != nil {
			return nil, fmt.Errorf("plugin lock %s: plugin %q: %w", path, name, err)
		}
	}
	return lock, nil
}

// Names returns the locked plugin names in order.
func (l *Lock) Names() []string {
	names := make([]string, 0, len(l.Plugins))
	for name := range l.Plugins {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// Save writes the lock atomically: a reader sees the old file or the new one,
// never a partial write.
func (l *Lock) Save(path string) error {
	data, err := json.MarshalIndent(l, "", "  ")
	if err != nil {
		return fmt.Errorf("encode plugin lock: %w", err)
	}
	data = append(data, '\n')
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // lock is meant to be readable and committed
		return fmt.Errorf("create plugin lock directory: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".plugins.lock-*")
	if err != nil {
		return fmt.Errorf("create plugin lock: %w", err)
	}
	defer os.Remove(tmp.Name()) //nolint:errcheck // gone after a successful rename
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write plugin lock: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync plugin lock: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close plugin lock: %w", err)
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil { //nolint:gosec // see above
		return fmt.Errorf("chmod plugin lock: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("replace plugin lock: %w", err)
	}
	return nil
}
