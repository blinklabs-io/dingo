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
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func writeDevPlugin(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dingo-plugin-devdemo")
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\n"), 0o755))
	return path
}

func TestResolverDevProviderNeedsExplicitOptIn(t *testing.T) {
	t.Parallel()
	path := writeDevPlugin(t)
	sel := plugin.Selection{
		Provider: DevScheme + path,
		Config:   map[string]any{"bucket": "b"},
	}
	r := Resolver{
		Store:    Store{Dir: t.TempDir()},
		LockPath: filepath.Join(t.TempDir(), DefaultLockName),
	}

	_, _, err := r.Apply(sel)
	require.ErrorContains(t, err, "without installation or signature verification")

	r.AllowDev = true
	got, res, err := r.Apply(sel)
	require.NoError(t, err)
	require.True(t, res.Dev)
	require.Equal(t, "devdemo", got.Provider)
	require.Equal(t, path, got.Config["command"])
	require.Equal(t, "b", got.Config["bucket"])
	require.NotContains(t, sel.Config, "command", "the input is not modified")

	for name, bad := range map[string]plugin.Selection{
		"a relative path":     {Provider: DevScheme + "relative/dingo-plugin-x"},
		"a missing file":      {Provider: DevScheme + "/nonexistent/dingo-plugin-x"},
		"a bad plugin name":   {Provider: DevScheme + "/tmp/Dingo Plugin"},
		"an explicit command": {Provider: DevScheme + path, Config: map[string]any{"command": "/bin/sh"}},
	} {
		_, _, err := r.Apply(bad)
		require.Error(t, err, name)
	}
}

func TestResolverFillsLockedPluginAndRefusesOverrides(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	index := publish(t, h.repo, demoRelease("v0.1.0"))
	h.signer.signIndex(t, h.repo, index)
	c, err := h.mgr.Prepare(context.Background(), h.ref("v0.1.0"))
	require.NoError(t, err)
	_, err = h.mgr.Install(c, c.Declared())
	require.NoError(t, err)
	r := Resolver{Store: h.mgr.Store, LockPath: h.mgr.LockPath}

	got, res, err := r.Apply(plugin.Selection{
		Provider: "demo", Config: map[string]any{"setting": 1},
	})
	require.NoError(t, err)
	require.True(t, res.Locked)
	require.Equal(t, index.Digest.String(), res.Digest)
	require.Contains(t, got.Config["command"], "dingo-plugin-demo")
	require.Equal(t, 1, got.Config["setting"])

	for _, key := range []string{"command", "permissions"} {
		_, _, err := r.Apply(plugin.Selection{
			Provider: "demo", Config: map[string]any{key: "x"},
		})
		require.ErrorContains(t, err, "set by the plugin lock", key)
	}

	// A provider the lock does not name is left to its own loader.
	same, res, err := r.Apply(plugin.Selection{Provider: "badger"})
	require.NoError(t, err)
	require.Equal(t, Resolved{}, res)
	require.Equal(t, "badger", same.Provider)

	// A locked plugin whose files changed is refused, not passed through.
	dir, err := h.mgr.Store.Path("demo", c.Digest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "dingo-plugin-demo"), []byte("evil"), 0o755,
	))
	_, _, err = r.Apply(plugin.Selection{Provider: "demo"})
	require.ErrorContains(t, err, "does not match the plugin lock")
}

func TestLoadLockRefusesWhatItCannotTrust(t *testing.T) {
	t.Parallel()
	good := `{"version":1,"plugins":{"demo":{"reference":"r/dingo-plugin-demo",` +
		`"version":"v1.0.0","digest":"sha256:` +
		`0000000000000000000000000000000000000000000000000000000000000000",` +
		`"platform":"linux/amd64","binary":"` +
		`1111111111111111111111111111111111111111111111111111111111111111",` +
		`"manifest":"2222222222222222222222222222222222222222222222222222222222222222",` +
		`"permissions":{"filesystemRead":[],"filesystemWrite":[],"networkConnect":[],` +
		`"networkListen":[],"exec":[],"maxMemoryBytes":0,"maxOpenFiles":0}}}}`
	write := func(content string) string {
		path := filepath.Join(t.TempDir(), DefaultLockName)
		require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
		return path
	}

	lock, err := LoadLock(write(good))
	require.NoError(t, err)
	require.Contains(t, lock.Plugins, "demo")

	missing, err := LoadLock(filepath.Join(t.TempDir(), "absent.lock"))
	require.NoError(t, err)
	require.Empty(t, missing.Plugins)

	for name, content := range map[string]string{
		"not json":         `plugins`,
		"unknown field":    `{"version":1,"plugins":{},"extra":true}`,
		"another version":  `{"version":2,"plugins":{}}`,
		"no version":       `{"plugins":{}}`,
		"bad plugin name":  `{"version":1,"plugins":{"../x":{}}}`,
		"incomplete entry": `{"version":1,"plugins":{"demo":{"reference":"r"}}}`,
	} {
		_, err := LoadLock(write(content))
		require.Error(t, err, name)
	}
}

func TestTrustPolicyValidation(t *testing.T) {
	t.Parallel()
	require.NoError(t, TrustPolicy{}.Validate())
	require.Equal(t, DefaultIdentities(), TrustPolicy{}.EffectiveIdentities())
	require.Error(t, TrustPolicy{Identities: []Identity{{Issuer: "i"}}}.Validate())
	require.Error(t, TrustPolicy{Identities: []Identity{{Issuer: "i", Subject: "("}}}.Validate())
}

func TestResolverRefusesUnpinnedCommandWithoutDevOptIn(t *testing.T) {
	t.Parallel()
	r := Resolver{
		Store:    Store{Dir: t.TempDir()},
		LockPath: filepath.Join(t.TempDir(), DefaultLockName),
	}
	builtin := plugin.Selection{Provider: "badger"}
	got, res, err := r.Apply(builtin)
	require.NoError(t, err)
	require.Equal(t, builtin, got)
	require.False(t, res.Dev)

	hand := plugin.Selection{
		Provider: "custom",
		Config:   map[string]any{"command": "/usr/local/bin/custom"},
	}
	_, _, err = r.Apply(hand)
	require.ErrorContains(t, err, "does not pin")

	r.AllowDev = true
	got, res, err = r.Apply(hand)
	require.NoError(t, err)
	require.True(t, res.Dev)
	require.Equal(t, hand, got)
}
