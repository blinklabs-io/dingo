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
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/blinklabs-io/dingo/plugin"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/sigstore/sigstore-go/pkg/root"
	"github.com/sigstore/sigstore-go/pkg/verify"
)

// Manager installs, lists, removes, verifies and updates plugins.
type Manager struct {
	Store    Store
	LockPath string
	Policy   TrustPolicy
	// Connect opens a repository. Nil selects RemoteConnector.
	Connect Connector
	// Platform is the os/arch to install. Empty selects the host's.
	Platform string
	// Trusted overrides the Sigstore trusted material, which Policy would
	// otherwise supply.
	Trusted root.TrustedMaterial

	// verifyOpts and loadEntity replace the production verification options
	// and the bundle decoder, so tests can verify against a virtual Sigstore.
	verifyOpts []verify.VerifierOption
	loadEntity func(context.Context, Repository, ocispec.Descriptor) (verify.SignedEntity, error)
}

func (m *Manager) connect(ctx context.Context, repository string) (Repository, error) {
	if m.Connect != nil {
		return m.Connect(ctx, repository)
	}
	return RemoteConnector()(ctx, repository)
}

func (m *Manager) platform() string {
	if m.Platform != "" {
		return m.Platform
	}
	return runtime.GOOS + "/" + runtime.GOARCH
}

// Candidate is a release that was fetched and verified but not installed.
type Candidate struct {
	*Artifact
	Signer Signer
	Tag    string
}

// Declared is what the release's manifest asks for.
func (c *Candidate) Declared() plugin.Permissions { return c.Manifest.Permissions }

// Prepare resolves ref to a digest, verifies its signature, and fetches the
// build for the platform. It writes nothing to disk. The release is trusted
// only after the signature on the index digest verifies; the platform layer is
// then covered by that digest.
func (m *Manager) Prepare(ctx context.Context, ref string) (*Candidate, error) {
	return m.prepare(ctx, ref, m.platform())
}

func (m *Manager) prepare(
	ctx context.Context, ref, platform string,
) (*Candidate, error) {
	if platform == "" {
		platform = m.platform()
	}
	repository, reference, err := SplitReference(ref)
	if err != nil {
		return nil, err
	}
	name, err := NameFromRepository(repository)
	if err != nil {
		return nil, err
	}
	repo, err := m.connect(ctx, repository)
	if err != nil {
		return nil, err
	}
	desc, index, err := resolveIndex(ctx, repo, reference)
	if err != nil {
		return nil, err
	}
	signer, err := m.verifyIndex(ctx, repo, desc)
	if err != nil {
		return nil, err
	}
	art, err := fetchPlatform(ctx, repo, desc, index, name, platform)
	if err != nil {
		return nil, err
	}
	if err := checkTagVersion(reference, art.Manifest.Version); err != nil {
		return nil, err
	}
	art.Repository = repository
	return &Candidate{Artifact: art, Signer: signer, Tag: reference}, nil
}

// Install writes a prepared release into the store and pins it in the lock.
// granted is what the operator approved; it must lie within what the manifest
// declares. Earlier releases of the plugin are removed once the lock names
// the new one.
func (m *Manager) Install(
	c *Candidate, granted plugin.Permissions,
) (LockEntry, error) {
	resolved, err := c.Declared().Narrow(&granted)
	if err != nil {
		return LockEntry{}, fmt.Errorf("granted permissions: %w", err)
	}
	unlock, err := m.lockGuard()
	if err != nil {
		return LockEntry{}, err
	}
	defer unlock() //nolint:errcheck // nothing to do if releasing fails
	lock, err := LoadLock(m.LockPath)
	if err != nil {
		return LockEntry{}, err
	}
	name := c.Manifest.Name
	placed, err := m.Store.put(name, c.Digest, c.files)
	if err != nil {
		return LockEntry{}, err
	}
	entry := LockEntry{
		Reference:   c.Repository,
		Version:     c.Manifest.Version,
		Digest:      c.Digest,
		Platform:    c.Platform,
		Binary:      sum(c.files.binary),
		Manifest:    sum(c.files.manifest),
		Permissions: GrantOf(resolved),
	}
	lock.Plugins[name] = entry
	if err := lock.Save(m.LockPath); err != nil {
		placed.Rollback()
		return LockEntry{}, err
	}
	placed.Commit()
	if _, err := m.Store.Prune(name, c.Digest); err != nil {
		return entry, err
	}
	return entry, nil
}

// lockGuard serializes read-modify-write cycles on the lock across processes,
// so two commands cannot each load the same lock and the later save drop the
// earlier command's entry.
func (m *Manager) lockGuard() (func() error, error) {
	if err := os.MkdirAll(filepath.Dir(m.LockPath), 0o755); err != nil { //nolint:gosec // see Lock.Save
		return nil, fmt.Errorf("create plugin lock directory: %w", err)
	}
	return lockFile(m.LockPath + ".guard")
}

// State is how an installed plugin compares with the lock.
type State string

const (
	StateOK       State = "ok"
	StateMismatch State = "mismatch"
	StateMissing  State = "missing"
	StateUnlocked State = "unlocked"
)

// Installed describes one plugin for `list`.
type Installed struct {
	Name  string
	Entry LockEntry
	State State
	// Detail is why the state is not ok.
	Detail string
}

// List reports every locked plugin and every directory in the store the lock
// does not name.
func (m *Manager) List() ([]Installed, error) {
	lock, err := LoadLock(m.LockPath)
	if err != nil {
		return nil, err
	}
	var out []Installed
	for _, name := range lock.Names() {
		entry := lock.Plugins[name]
		item := Installed{Name: name, Entry: entry, State: StateOK}
		if _, err := m.Store.Check(name, entry); err != nil {
			item.State = StateMismatch
			item.Detail = err.Error()
			if dir, perr := m.Store.Path(name, entry.Digest); perr == nil {
				if _, serr := statDir(dir); errors.Is(serr, fs.ErrNotExist) {
					item.State = StateMissing
				}
			}
		}
		out = append(out, item)
	}
	names, err := m.Store.Names()
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if _, ok := lock.Plugins[name]; !ok {
			out = append(out, Installed{
				Name:   name,
				State:  StateUnlocked,
				Detail: "installed but not in the lock; the node will not start it",
			})
		}
	}
	return out, nil
}

// Remove deletes a plugin from the store and the lock.
func (m *Manager) Remove(name string) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	unlock, err := m.lockGuard()
	if err != nil {
		return err
	}
	defer unlock() //nolint:errcheck // nothing to do if releasing fails
	lock, err := LoadLock(m.LockPath)
	if err != nil {
		return err
	}
	_, locked := lock.Plugins[name]
	names, err := m.Store.Names()
	if err != nil {
		return err
	}
	present := false
	for _, n := range names {
		present = present || n == name
	}
	if !locked && !present {
		return fmt.Errorf("plugin %q is not installed", name)
	}
	delete(lock.Plugins, name)
	if err := lock.Save(m.LockPath); err != nil {
		return err
	}
	return m.Store.Remove(name)
}

// Verify checks the files on disk against the lock, which is what the node
// checks at start. With online set it also fetches the locked digest again,
// verifies its signature, and confirms the installed files are what that
// signed release contains.
func (m *Manager) Verify(ctx context.Context, name string, online bool) error {
	lock, err := LoadLock(m.LockPath)
	if err != nil {
		return err
	}
	entry, ok := lock.Plugins[name]
	if !ok {
		return fmt.Errorf("plugin %q is not in the plugin lock", name)
	}
	if _, err := m.Store.Check(name, entry); err != nil {
		return err
	}
	if !online {
		return nil
	}
	c, err := m.prepare(ctx, entry.Reference+"@"+entry.Digest, entry.Platform)
	if err != nil {
		return err
	}
	if sum(c.files.binary) != entry.Binary || sum(c.files.manifest) != entry.Manifest {
		return errors.New("the signed release does not match the locked files")
	}
	return nil
}

// Update is the result of looking for a newer release.
type Update struct {
	Name      string
	Current   LockEntry
	Candidate *Candidate
	// Newer is false when the candidate is the release already installed.
	Newer bool
	// Wider is true when the candidate asks for permissions beyond the grant.
	Wider bool
}

// CheckUpdate prepares the release to update name to: tag, or the highest
// vX.Y.Z tag of the repository when tag is empty. It installs nothing.
func (m *Manager) CheckUpdate(
	ctx context.Context, name, tag string,
) (*Update, error) {
	lock, err := LoadLock(m.LockPath)
	if err != nil {
		return nil, err
	}
	entry, ok := lock.Plugins[name]
	if !ok {
		return nil, fmt.Errorf("plugin %q is not in the plugin lock", name)
	}
	explicit := tag
	if tag == "" {
		repo, err := m.connect(ctx, entry.Reference)
		if err != nil {
			return nil, err
		}
		if tag, err = latestTag(ctx, repo); err != nil {
			return nil, err
		}
	}
	c, err := m.prepare(ctx, entry.Reference+":"+tag, entry.Platform)
	if err != nil {
		return nil, err
	}
	if explicit == "" {
		if err := checkNotOlder(entry, c); err != nil {
			return nil, err
		}
	}
	wider := widerThan(c.Declared(), entry.Permissions.Permissions())
	return &Update{
		Name:      name,
		Current:   entry,
		Candidate: c,
		Newer:     c.Digest != entry.Digest,
		Wider:     wider,
	}, nil
}

// checkTagVersion refuses a release reached through a vX.Y.Z tag whose signed
// manifest names another version. A digest or any other reference is not a
// version claim and is left alone.
func checkTagVersion(reference, manifestVersion string) error {
	if _, ok := parseSemver(reference); !ok {
		return nil
	}
	if v, ok := parseSemver("v" + strings.TrimPrefix(manifestVersion, "v")); ok {
		if t, _ := parseSemver(reference); t == v {
			return nil
		}
	}
	return fmt.Errorf(
		"tag %q resolves to a release whose signed manifest names version %q; "+
			"refusing a release published under a tag for a different version",
		reference, manifestVersion,
	)
}

// checkNotOlder refuses an update chosen without an explicit tag when the
// candidate is older than the installed release, so a stale release is never
// offered as an update. An installed version that is not vX.Y.Z cannot be
// ordered against it, so that is refused too, and a candidate of the same
// version is left to the digest comparison. Naming a tag with --to still
// allows moving to an older release.
func checkNotOlder(current LockEntry, c *Candidate) error {
	if c.Digest == current.Digest {
		return nil
	}
	cur, ok := parseSemver("v" + strings.TrimPrefix(current.Version, "v"))
	if !ok {
		return fmt.Errorf(
			"installed version %q is not vX.Y.Z, so latest release %s "+
				"cannot be compared with it; name the release to install with --to",
			current.Version, c.Manifest.Version,
		)
	}
	cand, _ := parseSemver("v" + strings.TrimPrefix(c.Manifest.Version, "v"))
	if compareVersions(cand, cur) < 0 {
		return fmt.Errorf(
			"latest release %s is older than installed %s; "+
				"name the release to install with --to to downgrade",
			c.Manifest.Version, current.Version,
		)
	}
	return nil
}

func statDir(path string) (os.FileInfo, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%s is not a directory", path)
	}
	return info, nil
}

// widerThan reports whether declared asks for anything granted does not
// allow, so an update that grows a plugin's reach is approved again.
func widerThan(declared, granted plugin.Permissions) bool {
	lists := plugin.Permissions{
		FilesystemRead:  declared.FilesystemRead,
		FilesystemWrite: declared.FilesystemWrite,
		NetworkConnect:  declared.NetworkConnect,
		NetworkListen:   declared.NetworkListen,
		Exec:            declared.Exec,
	}
	if _, err := granted.Narrow(&lists); err != nil {
		return true
	}
	// Zero declares no limit, which exceeds any limit that was granted.
	exceeds := func(declared, granted uint64) bool {
		return granted != 0 && (declared == 0 || declared > granted)
	}
	return exceeds(declared.MaxMemoryBytes, granted.MaxMemoryBytes) ||
		exceeds(uint64(declared.MaxOpenFiles), uint64(granted.MaxOpenFiles))
}
