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

package mesh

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

// defaultProviderPort is the TCP port the Mesh listener uses when the
// node's configuration does not set one.
const defaultProviderPort uint = 8080

type ProviderConfig struct {
	Port uint                `yaml:"port"`
	TLS  apiconfig.TLSPolicy `yaml:"tls"`
	// MaxRequestBodyBytes bounds a request body. The default is
	// DefaultMaxRequestBodyBytes, zero is unlimited and a negative value is
	// rejected.
	MaxRequestBodyBytes int64 `yaml:"maxRequestBodyBytes"`
}

// DefaultMaxRequestBodyBytes is the default request body bound: 16 MiB. The
// largest legitimate bodies describe one transaction of at most 16384 bytes
// (the mainnet maxTxSize): as hex, at most 32 KiB, or as operations. At 36
// bytes per input a transaction has at most 455 inputs, construction accepts
// one lovelace operation per input and output, and an operation is well under
// 1 KiB of JSON, so a construction request stays under 1 MiB. Operations
// listing native assets are bounded by the same transaction size: at no less
// than 3 bytes of CBOR per asset a transaction carries under 5500 assets, and
// at under 1 KiB of JSON per asset operation that is under 6 MiB. The default
// leaves headroom over all of these.
const DefaultMaxRequestBodyBytes int64 = 16 << 20

// providerDefaults returns the configuration the plugin host applies
// before decoding the node's own settings over it. RegisterProvider
// hands this to plugin.Register, so it is the single definition of the
// Mesh provider's defaults.
func providerDefaults() ProviderConfig {
	return ProviderConfig{
		Port:                defaultProviderPort,
		MaxRequestBodyBytes: DefaultMaxRequestBodyBytes,
	}
}

type ProviderDependencies struct {
	// Listen transfers a socket to the server. Nil uses net.Listen.
	Listen      func(string, string) (net.Listener, error)
	Logger      *slog.Logger
	LedgerState MeshLedgerState
	Database    MeshDatabase
	Chain       MeshChain
	Mempool     MeshMempool
	// Ready gates the IndexerDB-backed routes with an IndexerDB. Nil serves
	// everything.
	Ready              apiready.Check
	Host               string
	Network            string
	NetworkMagic       uint32
	GenesisHash        string
	CORSAllowedOrigins []string
}

func RegisterProvider(host *plugin.Host) error {
	return plugin.Register(
		host,
		plugin.Descriptor{
			Capability:  plugin.CapabilityAPIMesh,
			Name:        "builtin",
			Description: "built-in Mesh-compatible Rosetta HTTP API",
			Storage: plugin.StorageRequirements{
				Tier:     plugin.StorageTierAPI,
				Features: []plugin.StorageFeature{plugin.StorageFeatureMesh},
			},
		},
		providerDefaults,
		func(_ context.Context, cfg ProviderConfig, deps ProviderDependencies) (*Server, plugin.Instance, error) {
			if cfg.MaxRequestBodyBytes < 0 {
				return nil, nil, errors.New(
					"mesh: plugins.api.mesh.config.maxRequestBodyBytes must not be negative",
				)
			}
			tls, err := cfg.TLS.Resolve("plugins.api.mesh.config.tls")
			if err != nil {
				return nil, nil, fmt.Errorf("mesh: %w", err)
			}
			server, err := NewServer(ServerConfig{
				Listen: deps.Listen,
				Logger: deps.Logger, LedgerState: deps.LedgerState,
				Database: deps.Database, Chain: deps.Chain, Mempool: deps.Mempool,
				Ready: deps.Ready,
				ListenAddress: net.JoinHostPort(
					deps.Host,
					strconv.FormatUint(uint64(cfg.Port), 10),
				),
				Network: deps.Network, NetworkMagic: deps.NetworkMagic,
				GenesisHash:         deps.GenesisHash,
				CORSAllowedOrigins:  deps.CORSAllowedOrigins,
				TLS:                 tls,
				MaxRequestBodyBytes: cfg.MaxRequestBodyBytes,
			})
			if err != nil {
				return nil, nil, err
			}
			return server, server, nil
		},
	)
}
