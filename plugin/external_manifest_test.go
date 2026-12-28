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

package plugin

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/pluginfixture"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin/pluginrpc"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// privateDir returns a directory only the owner can write, which the host
// requires of a directory holding a secret file whatever the umask.
func privateDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o700))
	return dir
}

func TestPermissionsNarrow(t *testing.T) {
	t.Parallel()
	manifest := Permissions{
		FilesystemRead: []string{"/var/lib/widget"},
		NetworkConnect: []string{"example.org:443"},
		Exec:           []string{"/usr/bin/tool"},
		MaxMemoryBytes: 100,
	}
	t.Run("nil request grants the manifest", func(t *testing.T) {
		t.Parallel()
		got, err := manifest.narrow(nil)
		require.NoError(t, err)
		require.Equal(t, manifest, got)
	})
	t.Run("omitted lists keep the manifest's", func(t *testing.T) {
		t.Parallel()
		got, err := manifest.narrow(&Permissions{})
		require.NoError(t, err)
		require.Equal(t, manifest, got)
	})
	t.Run("narrowing", func(t *testing.T) {
		t.Parallel()
		got, err := manifest.narrow(&Permissions{
			FilesystemRead: []string{"/var/lib/widget/sub"},
			NetworkConnect: []string{},
			MaxMemoryBytes: 50,
		})
		require.NoError(t, err)
		require.Equal(t, []string{"/var/lib/widget/sub"}, got.FilesystemRead)
		require.Empty(t, got.NetworkConnect, "empty list revokes")
		require.Equal(t, manifest.Exec, got.Exec)
		require.Equal(t, uint64(50), got.MaxMemoryBytes)
	})
	for name, tc := range map[string]struct {
		request Permissions
		want    string
	}{
		"sibling path": {
			Permissions{FilesystemRead: []string{"/var/lib/widget2"}},
			"filesystemRead \"/var/lib/widget2\"",
		},
		"parent path": {
			Permissions{FilesystemRead: []string{"/var/lib"}},
			"filesystemRead \"/var/lib\"",
		},
		"traversal": {
			Permissions{FilesystemRead: []string{"/var/lib/widget/../x"}},
			"filesystemRead",
		},
		"unlisted write": {
			Permissions{FilesystemWrite: []string{"/var/lib/widget"}},
			"filesystemWrite",
		},
		"other network": {
			Permissions{NetworkConnect: []string{"evil.example:443"}},
			"networkConnect",
		},
		"listen": {
			Permissions{NetworkListen: []string{"0.0.0.0:80"}},
			"networkListen",
		},
		"exec": {
			Permissions{Exec: []string{"/bin/sh"}},
			"exec",
		},
		"memory": {
			Permissions{MaxMemoryBytes: 101},
			"maxMemoryBytes 101 exceeds",
		},
	} {
		t.Run("widening refused: "+name, func(t *testing.T) {
			t.Parallel()
			_, err := manifest.narrow(&tc.request)
			require.ErrorContains(t, err, "widen the plugin manifest")
			require.ErrorContains(t, err, tc.want)
		})
	}
	t.Run("an unlimited manifest may be limited", func(t *testing.T) {
		t.Parallel()
		got, err := (Permissions{}).narrow(&Permissions{MaxOpenFiles: 8})
		require.NoError(t, err)
		require.Equal(t, uint32(8), got.MaxOpenFiles)
	})
}

func TestValidateSettings(t *testing.T) {
	t.Parallel()
	const schema = `{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}`
	doc, err := validateSettings(schema, map[string]any{"n": 3})
	require.NoError(t, err)
	require.JSONEq(t, `{"n":3}`, string(doc))

	_, err = validateSettings(schema, map[string]any{"n": "three"})
	require.ErrorContains(t, err, "does not satisfy its schema")
	_, err = validateSettings(schema, nil)
	require.ErrorContains(t, err, "does not satisfy its schema")
	_, err = validateSettings(`{"type":12}`, nil)
	require.ErrorContains(t, err, "schema is invalid")
	_, err = validateSettings("", map[string]any{"any": true})
	require.NoError(t, err, "an empty schema accepts anything")
}

// A rejected setting is often a secret read from a file or the environment,
// so the error names where the schema refused it and why, never the value.
func TestValidateSettingsErrorOmitsRejectedValues(t *testing.T) {
	t.Parallel()
	const secret = "hunter2-SECRET-value"
	for name, tc := range map[string]struct {
		schema   string
		settings map[string]any
		want     []string
	}{
		"type": {
			schema:   `{"type":"object","properties":{"token":{"type":"integer"}}}`,
			settings: map[string]any{"token": secret},
			want:     []string{"/properties/token", "type"},
		},
		"enum": {
			schema:   `{"type":"object","properties":{"token":{"enum":["x"]}}}`,
			settings: map[string]any{"token": secret},
			want:     []string{"/properties/token", "enum"},
		},
		"minLength": {
			schema:   `{"type":"object","properties":{"token":{"minLength":99}}}`,
			settings: map[string]any{"token": secret},
			want:     []string{"/properties/token", "minLength"},
		},
		"pattern": {
			schema:   `{"type":"object","properties":{"token":{"pattern":"^a$"}}}`,
			settings: map[string]any{"token": secret},
			want:     []string{"/properties/token", "pattern"},
		},
		"required": {
			schema:   `{"type":"object","required":["greeting"]}`,
			settings: map[string]any{"token": secret},
			want:     []string{"root violates required"},
		},
		"additionalProperties": {
			schema:   `{"type":"object","additionalProperties":false}`,
			settings: map[string]any{"token": secret},
			want:     []string{"root violates additionalProperties"},
		},
		"nested ref": {
			schema: `{"type":"object","properties":{"a":{"type":"object",` +
				`"properties":{"token":{"$ref":"#/$defs/n"}}}},` +
				`"$defs":{"n":{"type":"integer"}}}`,
			settings: map[string]any{
				"a": map[string]any{"token": secret},
			},
			want: []string{"/$defs/n", "type"},
		},
		"anyOf": {
			schema: `{"type":"object","properties":{"token":{"anyOf":` +
				`[{"type":"integer"},{"minLength":99}]}}}`,
			settings: map[string]any{"token": secret},
			want: []string{
				"/properties/token/anyOf/0", "/properties/token/anyOf/1",
				"type", "minLength",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := validateSettings(tc.schema, tc.settings)
			require.ErrorContains(t, err, "does not satisfy its schema")
			require.NotContains(t, err.Error(), secret)
			require.NotContains(t, err.Error(), "SECRET")
			for _, w := range tc.want {
				require.ErrorContains(t, err, w)
			}
		})
	}
}

func TestResolveSettings(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	secret := filepath.Join(dir, "secret")
	require.NoError(t, os.WriteFile(secret, []byte("s3cret\n"), 0o600))
	env := func(name string) (string, bool) {
		v, ok := map[string]string{"WIDGET_TOKEN": "tok"}[name]
		return v, ok
	}

	got, err := ExternalConfig{
		Settings:      map[string]any{"plain": 1},
		SettingsFiles: map[string]string{"password": secret},
		SettingsEnv:   map[string]string{"token": "WIDGET_TOKEN"},
	}.resolveSettings(env)
	require.NoError(t, err)
	require.Equal(t, map[string]any{
		"plain": 1, "password": "s3cret", "token": "tok",
	}, got)

	_, err = ExternalConfig{
		Settings:    map[string]any{"token": "x"},
		SettingsEnv: map[string]string{"token": "WIDGET_TOKEN"},
	}.resolveSettings(env)
	require.ErrorContains(t, err, "set more than once")
	_, err = ExternalConfig{
		SettingsEnv: map[string]string{"token": "UNSET"},
	}.resolveSettings(env)
	require.ErrorContains(t, err, "variable UNSET is not set")
	_, err = ExternalConfig{
		SettingsFiles: map[string]string{"p": filepath.Join(dir, "none")},
	}.resolveSettings(env)
	require.ErrorContains(t, err, "read plugin setting \"p\"")
}

func TestCheckManifest(t *testing.T) {
	t.Parallel()
	here := runtime.GOOS + "/" + runtime.GOARCH
	require.NoError(t, checkManifest(&pluginrpc.Manifest{
		Platforms:            []string{"plan9/mips", here},
		RequiredHostServices: []string{"log", "metrics"},
		StorageTier:          "core",
		StorageFeatures:      []string{"bark"},
	}))
	require.NoError(t, checkManifest(&pluginrpc.Manifest{}))
	require.ErrorContains(
		t, checkManifest(&pluginrpc.Manifest{Platforms: []string{"plan9/mips"}}),
		"supports platforms",
	)
	require.ErrorContains(
		t, checkManifest(&pluginrpc.Manifest{RequiredHostServices: []string{"gpu"}}),
		"host service \"gpu\"",
	)
	require.ErrorContains(
		t, checkManifest(&pluginrpc.Manifest{StorageTier: "gold"}),
		"unknown storage tier",
	)
	require.ErrorContains(
		t, checkManifest(&pluginrpc.Manifest{
			StorageTier: "api", StorageFeatures: []string{"nope"},
		}),
		"unknown storage feature",
	)
	require.ErrorContains(
		t, checkManifest(&pluginrpc.Manifest{StorageFeatures: []string{"bark"}}),
		"without a storage tier",
	)
}

// recordHandler delivers every record to a channel so a test blocks on the
// record it expects.
type recordHandler struct {
	ch    chan slog.Record
	attrs []slog.Attr
}

func (h *recordHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordHandler) Handle(_ context.Context, r slog.Record) error {
	r = r.Clone()
	r.AddAttrs(h.attrs...)
	h.ch <- r
	return nil
}

func (h *recordHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return &recordHandler{ch: h.ch, attrs: append(slices.Clip(h.attrs), a...)}
}

func (h *recordHandler) WithGroup(string) slog.Handler { return h }

func recordAttrs(r slog.Record) map[string]string {
	out := map[string]string{"msg": r.Message, "level": r.Level.String()}
	r.Attrs(func(a slog.Attr) bool {
		out[a.Key] = a.Value.String()
		return true
	})
	return out
}

// captureLogs routes the host's logger to a channel.
func (h *externalHarness) captureLogs() <-chan slog.Record {
	ch := make(chan slog.Record, 1024)
	h.host.SetLogger(slog.New(&recordHandler{ch: ch}))
	return ch
}

// awaitRecord blocks until a record satisfies match.
func awaitRecord(
	t *testing.T,
	ch <-chan slog.Record,
	match func(map[string]string) bool,
) map[string]string {
	t.Helper()
	for {
		r := testutil.RequireReceive(t, ch, testutil.AsyncWait, "log record")
		if attrs := recordAttrs(r); match(attrs) {
			return attrs
		}
	}
}

func isMsg(msg string) func(map[string]string) bool {
	return func(a map[string]string) bool { return a["msg"] == msg }
}

func gatherValue(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	labels map[string]string,
) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
	metric:
		for _, m := range fam.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			for k, v := range labels {
				if got[k] != v {
					continue metric
				}
			}
			if m.GetCounter() != nil {
				return m.GetCounter().GetValue(), true
			}
			return m.GetGauge().GetValue(), true
		}
	}
	return 0, false
}

func TestExternalPluginManifest(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("external plugins use Unix sockets and signals")
	}
	binary := pluginfixture.Build(t)
	rich := []string{"-rich"}
	const instance = "example.widget/testplugin"

	t.Run("settings are validated and delivered", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		logs := h.captureLogs()
		_, err := h.resolve(t, rich, map[string]any{
			"settings": map[string]any{"greeting": "hello"},
		})
		require.NoError(t, err)
		got := awaitRecord(t, logs, isMsg("configured"))
		require.JSONEq(t, `{"greeting":"hello"}`, got["settings"])
		require.Equal(t, "/var/lib/widget", got["read"])
		require.Equal(t, "example.org:443", got["connect"])
	})

	t.Run("invalid settings refuse startup", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		reg := prometheus.NewRegistry()
		_, setErr := h.host.SetMetrics(reg)
		require.NoError(t, setErr)
		for name, settings := range map[string]map[string]any{
			"wrong type": {"greeting": 5},
			"missing":    {},
			"unknown":    {"greeting": "x", "extra": true},
		} {
			_, err := h.resolve(t, rich, map[string]any{"settings": settings})
			require.ErrorContains(t, err, "does not satisfy its schema", name)
			require.True(t, h.exited(t), name)
		}
		v, ok := gatherValue(t, reg, "dingo_plugin_failures_total",
			map[string]string{"plugin": instance, "reason": "config"})
		require.True(t, ok)
		require.Equal(t, float64(3), v)
	})

	t.Run("settings come from a host file", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		logs := h.captureLogs()
		path := filepath.Join(privateDir(t), "greeting")
		require.NoError(t, os.WriteFile(path, []byte("from file\n"), 0o600))
		_, err := h.resolve(t, rich, map[string]any{
			"settingsFiles": map[string]any{"greeting": path},
		})
		require.NoError(t, err)
		got := awaitRecord(t, logs, isMsg("configured"))
		require.JSONEq(t, `{"greeting":"from file"}`, got["settings"])
	})

	t.Run("operator narrows permissions", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		logs := h.captureLogs()
		_, err := h.resolve(t, rich, map[string]any{
			"settings": map[string]any{"greeting": "hi"},
			"permissions": map[string]any{
				"filesystemRead": []string{"/var/lib/widget/cache"},
				"networkConnect": []string{},
			},
		})
		require.NoError(t, err)
		got := awaitRecord(t, logs, isMsg("configured"))
		require.Equal(t, "/var/lib/widget/cache", got["read"])
		require.Empty(t, got["connect"])
	})

	t.Run("operator cannot widen permissions", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		_, err := h.resolve(t, rich, map[string]any{
			"settings": map[string]any{"greeting": "hi"},
			"permissions": map[string]any{
				"filesystemRead": []string{"/var/lib/widget", "/etc"},
			},
		})
		require.ErrorContains(t, err, "widen the plugin manifest")
		require.ErrorContains(t, err, `filesystemRead "/etc"`)
		require.True(t, h.exited(t))
	})

	t.Run("platform mismatch refuses startup", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		_, err := h.resolve(t, []string{"-platform=plan9/mips"}, nil)
		require.ErrorContains(t, err, "supports platforms")
		require.True(t, h.exited(t))
	})

	t.Run("plugin logs carry its name and version", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		logs := h.captureLogs()
		client, err := h.resolve(t, nil, nil)
		require.NoError(t, err)
		_, err = client.Check(
			t.Context(), &healthpb.HealthCheckRequest{Service: "log"},
		)
		require.NoError(t, err)
		got := awaitRecord(t, logs, isMsg("widget says hi"))
		require.Equal(t, "WARN", got["level"])
		require.Equal(t, "v", got["k"])
		require.Equal(t, "testplugin", got["plugin"])
		require.Equal(t, "1.2.3", got["plugin_version"])
		require.Equal(t, "example.widget/v0", got["capability"])
	})

	t.Run("plugin metrics and lifecycle are exported", func(t *testing.T) {
		t.Parallel()
		h := newExternalHarness(t, binary)
		logs := h.captureLogs()
		reg := prometheus.NewRegistry()
		_, setErr := h.host.SetMetrics(reg)
		require.NoError(t, setErr)
		client, err := h.resolve(t, nil, nil)
		require.NoError(t, err)
		for range 2 {
			_, err = client.Check(
				t.Context(), &healthpb.HealthCheckRequest{Service: "x"},
			)
			require.NoError(t, err)
		}
		v, ok := gatherValue(t, reg, "testplugin_requests_total",
			map[string]string{"plugin": instance})
		require.True(t, ok, "plugin counter is not exported")
		require.Equal(t, float64(2), v)
		for _, event := range []string{"launch", "negotiate", "ready"} {
			v, ok := gatherValue(
				t, reg, "dingo_plugin_lifecycle_events_total",
				map[string]string{"plugin": instance, "event": event},
			)
			require.True(t, ok, event)
			require.Equal(t, float64(1), v, event)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		require.NoError(t, h.host.Stop(ctx))
		_, ok = gatherValue(t, reg, "testplugin_requests_total",
			map[string]string{"plugin": instance})
		require.False(t, ok, "stopped plugin's metric is still exported")
		// A collector left registered would scrape the stopped plugin on the
		// gather above and log the failure. Gather is synchronous, so a
		// sentinel logged after it follows every such record.
		h.host.log().Info("scrape sentinel")
		for {
			rec := awaitRecord(t, logs, func(map[string]string) bool { return true })
			require.NotEqual(
				t, "scrape plugin metrics failed", rec["msg"],
				"stopped plugin is still scraped",
			)
			if rec["msg"] == "scrape sentinel" {
				break
			}
		}
	})
}
