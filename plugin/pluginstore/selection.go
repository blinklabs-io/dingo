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
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/blinklabs-io/dingo/plugin"
)

// DevScheme prefixes a provider that runs a local executable, as in
// file:///path/to/dingo-plugin-name.
const DevScheme = plugin.DevProviderScheme

// Resolver turns a provider selection into one the plugin host can start,
// using only plugins that plugins.lock pins and whose files still match it.
type Resolver struct {
	Store    Store
	LockPath string
	// AllowDev permits file:// providers, which skip installation and
	// verification. It is off unless the operator opts in explicitly.
	AllowDev bool
}

// Resolved describes what Apply did to a selection.
type Resolved struct {
	// Name is the provider name the plugin registers under.
	Name string
	// Dev is true for a file:// provider, which nothing verified.
	Dev bool
	// Locked is true for a provider pinned by plugins.lock.
	Locked bool
	Digest string
}

// Apply returns the selection with its launch settings filled in. A provider
// that the lock names gets its verified executable as `command` and its
// granted permissions; a file:// provider, or an unlocked provider with a
// hand-set `command`, is accepted only with AllowDev. Any other provider is
// returned unchanged, as a built-in.
//
// A selection that already sets `command` or `permissions` for a locked or
// file:// provider is refused: two sources for the executable would let the
// lock be bypassed.
func (r Resolver) Apply(sel plugin.Selection) (plugin.Selection, Resolved, error) {
	if path, ok := strings.CutPrefix(sel.Provider, DevScheme); ok {
		return r.applyDev(sel, path)
	}
	if !nameRE.MatchString(sel.Provider) {
		// Not a plugin name, so the lock cannot pin it; a hand-set command
		// still needs the development opt-in.
		return r.applyUnlocked(sel)
	}
	lock, err := LoadLock(r.LockPath)
	if err != nil {
		return sel, Resolved{}, err
	}
	if _, ok := lock.Plugins[sel.Provider]; !ok {
		return r.applyUnlocked(sel)
	}
	if err := refuseOverrides(sel); err != nil {
		return sel, Resolved{}, err
	}
	launch, err := r.Store.Resolve(lock, sel.Provider)
	if err != nil {
		return sel, Resolved{}, err
	}
	out := cloneSelection(sel)
	out.Config["command"] = launch.Command
	out.Config["permissions"] = permissionsConfig(launch.Permissions)
	return out, Resolved{
		Name: launch.Name, Locked: true, Digest: launch.Digest,
	}, nil
}

// applyUnlocked handles a provider the lock does not name. A built-in has no
// `command` and passes through; a hand-set `command` starts an executable that
// nothing verified, so it is allowed only with the development opt-in.
func (r Resolver) applyUnlocked(sel plugin.Selection) (plugin.Selection, Resolved, error) {
	if _, set := sel.Config["command"]; !set {
		return sel, Resolved{}, nil
	}
	if !r.AllowDev {
		return sel, Resolved{}, fmt.Errorf(
			"provider %q sets a command that the plugin lock does not pin; "+
				"install the plugin, or enable development plugins in the plugin store configuration",
			sel.Provider,
		)
	}
	return sel, Resolved{Name: sel.Provider, Dev: true}, nil
}

func (r Resolver) applyDev(
	sel plugin.Selection, rawPath string,
) (plugin.Selection, Resolved, error) {
	if !r.AllowDev {
		return sel, Resolved{}, fmt.Errorf(
			"provider %q runs a local plugin without installation or signature verification; "+
				"enable development plugins in the plugin store configuration to allow it",
			sel.Provider,
		)
	}
	path, err := url.PathUnescape(rawPath)
	if err != nil || !filepath.IsAbs(path) {
		return sel, Resolved{}, fmt.Errorf(
			"provider %q needs an absolute path, as file:///path/to/dingo-plugin-name",
			sel.Provider,
		)
	}
	name, _ := plugin.DevProviderName(sel.Provider)
	if err := ValidateName(name); err != nil {
		return sel, Resolved{}, fmt.Errorf("provider %q: %w", sel.Provider, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return sel, Resolved{}, fmt.Errorf("development plugin: %w", err)
	}
	if !info.Mode().IsRegular() {
		return sel, Resolved{}, errors.New("development plugin is not a regular file")
	}
	if err := refuseOverrides(sel); err != nil {
		return sel, Resolved{}, err
	}
	out := cloneSelection(sel)
	out.Provider = name
	out.Config["command"] = path
	return out, Resolved{Name: name, Dev: true}, nil
}

func refuseOverrides(sel plugin.Selection) error {
	for _, key := range []string{"command", "permissions"} {
		if _, set := sel.Config[key]; set {
			return fmt.Errorf(
				"provider %q: %q is set by the plugin lock and cannot be configured",
				sel.Provider, key,
			)
		}
	}
	return nil
}

func cloneSelection(sel plugin.Selection) plugin.Selection {
	out := sel
	out.Config = maps.Clone(sel.Config)
	if out.Config == nil {
		out.Config = map[string]any{}
	}
	return out
}

func permissionsConfig(p plugin.Permissions) map[string]any {
	return map[string]any{
		"filesystemRead":  p.FilesystemRead,
		"filesystemWrite": p.FilesystemWrite,
		"networkConnect":  p.NetworkConnect,
		"networkListen":   p.NetworkListen,
		"exec":            p.Exec,
		"maxMemoryBytes":  p.MaxMemoryBytes,
		"maxOpenFiles":    p.MaxOpenFiles,
	}
}
