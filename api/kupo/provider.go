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
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
	"github.com/blinklabs-io/dingo/internal/apiready"
	"github.com/blinklabs-io/dingo/plugin"
)

// ProviderConfig is the plugin configuration decoded by plugin.Host.
type ProviderConfig struct {
	Port uint                `yaml:"port"`
	TLS  apiconfig.TLSPolicy `yaml:"tls"`
	// MaxRequestBodyBytes bounds a request body. The default is
	// DefaultMaxRequestBodyBytes, zero is unlimited and a negative value is
	// rejected.
	MaxRequestBodyBytes int64 `yaml:"maxRequestBodyBytes"`
}

// ProviderDependencies are supplied by node composition.
type ProviderDependencies struct {
	// Listen transfers a socket to the server. Nil uses net.Listen.
	Listen             func(string, string) (net.Listener, error)
	Node               KupoNode
	Logger             *slog.Logger
	Host               string
	CORSAllowedOrigins []string
	// Ready gates the IndexerDB-backed routes with an IndexerDB. Nil serves
	// every route.
	Ready apiready.Check
}

// RegisterProvider registers the built-in Kupo-compatible provider.
func RegisterProvider(host *plugin.Host) error {
	return plugin.Register(
		host,
		plugin.Descriptor{
			Capability:  plugin.CapabilityAPIKupo,
			Name:        "builtin",
			Description: "built-in Kupo-compatible HTTP API",
			Storage: plugin.StorageRequirements{
				Tier:     plugin.StorageTierAPI,
				Features: []plugin.StorageFeature{plugin.StorageFeatureKupo},
			},
		},
		func() ProviderConfig {
			return ProviderConfig{
				Port:                1442,
				MaxRequestBodyBytes: DefaultMaxRequestBodyBytes,
			}
		},
		func(
			_ context.Context,
			cfg ProviderConfig,
			deps ProviderDependencies,
		) (*Server, plugin.Instance, error) {
			if cfg.MaxRequestBodyBytes < 0 {
				return nil, nil, errors.New(
					"kupo: plugins.api.kupo.config.maxRequestBodyBytes must not be negative",
				)
			}
			tls, err := cfg.TLS.Resolve("plugins.api.kupo.config.tls")
			if err != nil {
				return nil, nil, fmt.Errorf("kupo: %w", err)
			}
			server := New(Config{
				Listen: deps.Listen,
				ListenAddress: net.JoinHostPort(
					deps.Host,
					strconv.FormatUint(uint64(cfg.Port), 10),
				),
				CORSAllowedOrigins:  deps.CORSAllowedOrigins,
				TLS:                 tls,
				MaxRequestBodyBytes: cfg.MaxRequestBodyBytes,
			}, deps.Node, deps.Logger)
			server.ready = deps.Ready
			return server, server, nil
		},
	)
}
