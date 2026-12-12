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

package blockfrost

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
	"github.com/blinklabs-io/dingo/internal/apiready"
	"github.com/blinklabs-io/dingo/plugin"
)

type ProviderConfig struct {
	// AuthToken is ignored; API requests do not require authentication.
	AuthToken                       string `yaml:"authToken"`
	Port                            uint   `yaml:"port"`
	Host                            string `yaml:"host"`
	MaxConcurrentMutations          uint   `yaml:"maxConcurrentMutations"`
	MaxConcurrentMutationsPerClient uint   `yaml:"maxConcurrentMutationsPerClient"`
	MaxConcurrentPoolLists          uint   `yaml:"maxConcurrentPoolLists"`
	MaxConcurrentPoolListsPerClient uint   `yaml:"maxConcurrentPoolListsPerClient"`
	// MaxRequestBodyBytes bounds a request body. The default is
	// DefaultMaxRequestBodyBytes and zero is unlimited.
	MaxRequestBodyBytes int64               `yaml:"maxRequestBodyBytes"`
	TLS                 apiconfig.TLSPolicy `yaml:"tls"`
}

type ProviderDependencies struct {
	// Listen transfers a socket to the server. Nil uses net.Listen.
	Listen             func(string, string) (net.Listener, error)
	Node               BlockfrostNode
	Logger             *slog.Logger
	Host               string
	CORSAllowedOrigins []string
	// Ready gates the IndexerDB-backed routes with an IndexerDB. Nil serves
	// every route.
	Ready apiready.Check
}

// DefaultMaxRequestBodyBytes is the default request body bound: 16 MiB.
// The largest legitimate body is an evaluation request. A transaction is at
// most 16384 bytes (the mainnet maxTxSize), so 32 KiB as hex, and at 36 bytes
// per input it spends or references at most 455 UTxOs. Describing each as
// JSON takes under 16 KiB (a value is at most 5000 bytes, at most three times
// that as JSON), and reference scripts add at most 200 KiB of script, 400 KiB
// as hex. That totals about 7.5 MiB; the default doubles it. Transaction
// submission is raw CBOR of at most 16 KiB.
const DefaultMaxRequestBodyBytes int64 = 16 << 20

// DefaultProviderConfig returns the secure defaults for the built-in
// Blockfrost provider.
func DefaultProviderConfig() ProviderConfig {
	return ProviderConfig{
		Port:                3000,
		Host:                defaultListenHost,
		MaxRequestBodyBytes: DefaultMaxRequestBodyBytes,
	}
}

func RegisterProvider(host *plugin.Host) error {
	return plugin.Register(
		host,
		plugin.Descriptor{
			Capability:  plugin.CapabilityAPIBlockfrost,
			Name:        "builtin",
			Description: "built-in Blockfrost-compatible HTTP API",
			Storage: plugin.StorageRequirements{
				Tier: plugin.StorageTierAPI,
				Features: []plugin.StorageFeature{
					plugin.StorageFeatureBlockfrost,
				},
			},
		},
		DefaultProviderConfig,
		func(_ context.Context, cfg ProviderConfig, deps ProviderDependencies) (*Blockfrost, plugin.Instance, error) {
			tls, err := cfg.TLS.Resolve("plugins.api.blockfrost.config.tls")
			if err != nil {
				return nil, nil, fmt.Errorf("blockfrost: %w", err)
			}
			listenHost := cfg.Host
			if listenHost == "" {
				listenHost = deps.Host
			}
			listenHost = normalizeListenHost(listenHost)
			if cfg.MaxConcurrentMutations > 0 &&
				cfg.MaxConcurrentMutationsPerClient >
					cfg.MaxConcurrentMutations {
				return nil, nil, errors.New(
					"blockfrost: maxConcurrentMutationsPerClient must not exceed maxConcurrentMutations",
				)
			}
			if cfg.MaxConcurrentPoolLists > 0 &&
				cfg.MaxConcurrentPoolListsPerClient >
					cfg.MaxConcurrentPoolLists {
				return nil, nil, errors.New(
					"blockfrost: maxConcurrentPoolListsPerClient must not exceed maxConcurrentPoolLists",
				)
			}
			server := New(BlockfrostConfig{
				Listen: deps.Listen,
				ListenAddress: net.JoinHostPort(
					listenHost,
					strconv.FormatUint(uint64(cfg.Port), 10),
				),
				MaxConcurrentMutations:          cfg.MaxConcurrentMutations,
				MaxConcurrentMutationsPerClient: cfg.MaxConcurrentMutationsPerClient,
				MaxConcurrentPoolLists:          cfg.MaxConcurrentPoolLists,
				MaxConcurrentPoolListsPerClient: cfg.MaxConcurrentPoolListsPerClient,
				MaxRequestBodyBytes:             cfg.MaxRequestBodyBytes,
				CORSAllowedOrigins:              deps.CORSAllowedOrigins,
				TLS:                             tls,
			}, deps.Node, deps.Logger)
			server.ready = deps.Ready
			return server, server, nil
		},
	)
}

// normalizeListenHost strips one enclosing bracket pair so net.JoinHostPort,
// which adds its own brackets to IPv6 literals, does not double them.
func normalizeListenHost(host string) string {
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		return host[1 : len(host)-1]
	}
	return host
}
