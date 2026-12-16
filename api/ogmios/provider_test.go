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

package ogmios

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func TestProviderPropagatesMaxRequestBytesFromEnvironment(t *testing.T) {
	t.Parallel()

	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	t.Cleanup(func() {
		require.NoError(t, host.Stop(context.Background()))
	})
	selection := plugin.Selection{Provider: "builtin"}
	require.NoError(t, plugin.ApplyEnvironment(
		plugin.CapabilityAPIOgmios,
		&selection,
		[]string{"DINGO_PLUGINS_API_OGMIOS_CONFIG_MAX_REQUEST_BYTES=4096"},
	))

	srv, err := plugin.Resolve[*Server](
		t.Context(),
		host,
		plugin.CapabilityAPIOgmios,
		selection.Provider,
		selection.Config,
		ProviderDependencies{Host: "127.0.0.1"},
	)

	require.NoError(t, err)
	require.Equal(t, int64(4096), srv.maxRequestBytes)
}

func TestProviderMaxRequestBytesDefaultAndExplicitValues(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		config map[string]any
		want   int64
	}{
		{"default", nil, DefaultMaxRequestBytes},
		{"explicit zero is unlimited", map[string]any{"maxRequestBytes": 0}, 0},
		{"larger than default", map[string]any{
			"maxRequestBytes": 4 * DefaultMaxRequestBytes,
		}, 4 * DefaultMaxRequestBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			host := plugin.NewHost()
			require.NoError(t, RegisterProvider(host))
			t.Cleanup(func() {
				require.NoError(t, host.Stop(context.Background()))
			})

			srv, err := plugin.Resolve[*Server](
				t.Context(), host, plugin.CapabilityAPIOgmios, "builtin",
				tc.config, ProviderDependencies{Host: "127.0.0.1"},
			)

			require.NoError(t, err)
			require.Equal(t, tc.want, srv.maxRequestBytes)
		})
	}
}

func TestProviderRejectsNegativeMaxRequestBytes(t *testing.T) {
	t.Parallel()
	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	t.Cleanup(func() {
		require.NoError(t, host.Stop(context.Background()))
	})

	_, err := plugin.Resolve[*Server](
		t.Context(), host, plugin.CapabilityAPIOgmios, "builtin",
		map[string]any{"maxRequestBytes": -1},
		ProviderDependencies{Host: "127.0.0.1"},
	)

	require.ErrorContains(t, err, "plugins.api.ogmios.config.maxRequestBytes")
}

func TestProviderQueueBounds(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		config       map[string]any
		wantRequests int
		wantBytes    int64
	}{
		{"default is unlimited", nil, 0, 0},
		{"explicit values", map[string]any{
			"maxQueuedRequests": 16,
			"maxQueuedBytes":    4096,
		}, 16, 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			host := plugin.NewHost()
			require.NoError(t, RegisterProvider(host))
			t.Cleanup(func() {
				require.NoError(t, host.Stop(context.Background()))
			})

			srv, err := plugin.Resolve[*Server](
				t.Context(), host, plugin.CapabilityAPIOgmios, "builtin",
				tc.config, ProviderDependencies{Host: "127.0.0.1"},
			)

			require.NoError(t, err)
			require.Equal(t, tc.wantRequests, srv.maxQueuedRequests)
			require.Equal(t, tc.wantBytes, srv.maxQueuedBytes)
		})
	}
}

func TestProviderRejectsNegativeQueueBounds(t *testing.T) {
	t.Parallel()

	for _, key := range []string{"maxQueuedRequests", "maxQueuedBytes"} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			host := plugin.NewHost()
			require.NoError(t, RegisterProvider(host))
			t.Cleanup(func() {
				require.NoError(t, host.Stop(context.Background()))
			})

			_, err := plugin.Resolve[*Server](
				t.Context(), host, plugin.CapabilityAPIOgmios, "builtin",
				map[string]any{key: -1},
				ProviderDependencies{Host: "127.0.0.1"},
			)

			require.ErrorContains(t, err, "plugins.api.ogmios.config."+key)
		})
	}
}
