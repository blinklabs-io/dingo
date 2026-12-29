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

package dingo

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/plugin/pluginstore"
	"github.com/stretchr/testify/require"
)

// lockedBackupPlugin writes a plugin directory and a plugins.lock pinning it,
// as an install would, and returns the plugin directory and the executable.
func lockedBackupPlugin(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	sha := func(b []byte) string {
		h := sha256.Sum256(b)
		return hex.EncodeToString(h[:])
	}
	binary := []byte("#!/bin/sh\n")
	manifest := []byte(`{"name":"demo","version":"v0.1.0"}`)
	digest := sha(manifest)
	release := filepath.Join(dir, "demo", digest)
	require.NoError(t, os.MkdirAll(release, 0o755))
	bin := filepath.Join(release, "dingo-plugin-demo")
	require.NoError(t, os.WriteFile(bin, binary, 0o755))
	require.NoError(t, os.WriteFile(
		filepath.Join(release, "manifest.json"), manifest, 0o644,
	))
	lock := pluginstore.NewLock()
	lock.Plugins["demo"] = pluginstore.LockEntry{
		Reference: "registry.test/blinklabs-io/dingo-plugin-demo",
		Version:   "v0.1.0",
		Digest:    "sha256:" + digest,
		Platform:  "linux/amd64",
		Binary:    sha(binary),
		Manifest:  sha(manifest),
	}
	require.NoError(t, lock.Save(filepath.Join(dir, pluginstore.DefaultLockName)))
	return dir, bin
}

func newNodeWithBackupPlugin(dir string) (*Node, error) {
	cfg := NewConfig(
		WithNetworkMagic(1),
		WithListeners(ListenerConfig{
			ListenNetwork: "tcp", ListenAddress: "127.0.0.1:0",
		}),
		WithDatabasePath(filepath.Join(dir, "db")),
		WithPluginSelection(
			plugin.CapabilityStorageBackup, plugin.Selection{Provider: "demo"},
		),
	)
	WithPluginStore(internalconfig.PluginStoreConfig{Dir: dir})(&cfg)
	return New(cfg)
}

func TestNodeRefusesLockedPluginThatNoLongerMatchesLock(t *testing.T) {
	t.Parallel()
	dir, bin := lockedBackupPlugin(t)

	_, err := newNodeWithBackupPlugin(dir)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\nevil\n"), 0o755))
	_, err = newNodeWithBackupPlugin(dir)
	require.ErrorContains(t, err, "does not match the plugin lock")
}

func TestNodeKeepsLockedSelectionWhenNetworkMagicIsDerived(t *testing.T) {
	t.Parallel()
	dir, bin := lockedBackupPlugin(t)
	cfg := NewConfig(
		WithNetwork("preview"),
		WithListeners(ListenerConfig{
			ListenNetwork: "tcp", ListenAddress: "127.0.0.1:0",
		}),
		WithDatabasePath(filepath.Join(dir, "db")),
		WithPluginSelection(
			plugin.CapabilityStorageBackup, plugin.Selection{Provider: "demo"},
		),
		WithPluginStore(internalconfig.PluginStoreConfig{Dir: dir}),
	)
	n, err := New(cfg)
	require.NoError(t, err)
	got := n.config.pluginSelections[plugin.CapabilityStorageBackup]
	require.Equal(t, bin, got.Config["command"],
		"deriving the magic from the network name must not drop the lock's command")
}
