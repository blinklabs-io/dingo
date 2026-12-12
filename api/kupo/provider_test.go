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

package kupo

import (
	"context"
	"net"
	"testing"

	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/require"
)

func TestProviderMaxRequestBodyBytesDefaultAndExplicitValues(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		config map[string]any
		want   int64
	}{
		{"default", nil, DefaultMaxRequestBodyBytes},
		{"explicit zero is unlimited", map[string]any{"maxRequestBodyBytes": 0}, 0},
		{"larger than default", map[string]any{
			"maxRequestBodyBytes": 4 * DefaultMaxRequestBodyBytes,
		}, 4 * DefaultMaxRequestBodyBytes},
		{"smaller than default", map[string]any{
			"maxRequestBodyBytes": 4096,
		}, 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			host := plugin.NewHost()
			require.NoError(t, RegisterProvider(host))
			t.Cleanup(func() {
				require.NoError(t, host.Stop(context.Background()))
			})

			srv, err := plugin.Resolve[*Server](
				t.Context(), host, plugin.CapabilityAPIKupo, "builtin",
				tc.config,
				ProviderDependencies{
					Node: &mockNode{}, Host: "127.0.0.1",
					Listen: func(network, _ string) (net.Listener, error) {
						return net.Listen(network, "127.0.0.1:0")
					},
				},
			)

			require.NoError(t, err)
			require.Equal(t, tc.want, srv.config.MaxRequestBodyBytes)
		})
	}
}

func TestProviderRejectsNegativeMaxRequestBodyBytes(t *testing.T) {
	t.Parallel()
	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	t.Cleanup(func() {
		require.NoError(t, host.Stop(context.Background()))
	})

	_, err := plugin.Resolve[*Server](
		t.Context(), host, plugin.CapabilityAPIKupo, "builtin",
		map[string]any{"maxRequestBodyBytes": -1},
		ProviderDependencies{
			Node: &mockNode{}, Host: "127.0.0.1",
			Listen: func(network, _ string) (net.Listener, error) {
				return net.Listen(network, "127.0.0.1:0")
			},
		},
	)

	require.ErrorContains(t, err, "plugins.api.kupo.config.maxRequestBodyBytes")
}
