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

package utxorpc

import (
	"context"
	"fmt"
	"log/slog"
	"net"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
	"github.com/blinklabs-io/dingo/plugin"
)

type ProviderConfig struct {
	Port       uint                `yaml:"port"`
	Host       string              `yaml:"host"`
	TLS        apiconfig.TLSPolicy `yaml:"tls"`
	DatumIndex bool                `yaml:"datumIndex"`
	// MaxRequestBody caps each Connect request message, compressed and
	// decompressed. Zero or unset is unlimited.
	MaxRequestBody int `yaml:"maxRequestBody"`
}

type ProviderDependencies struct {
	// Listen transfers a socket to the server. Nil uses net.Listen.
	Listen             func(string, string) (net.Listener, error)
	Logger             *slog.Logger
	EventBus           UtxorpcEventBus
	LedgerState        UtxorpcLedgerState
	QueryDatabase      QueryDatabase
	Mempool            UtxorpcMempool
	Host               string
	CORSAllowedOrigins []string
}

func RegisterProvider(host *plugin.Host) error {
	return plugin.Register(
		host,
		plugin.Descriptor{
			Capability:  plugin.CapabilityAPIUtxorpc,
			Name:        "builtin",
			Description: "built-in UTxO RPC Connect server",
			Storage: plugin.StorageRequirements{
				Tier: plugin.StorageTierCore,
				Features: []plugin.StorageFeature{
					plugin.StorageFeatureTxHistoryBackfill,
					plugin.StorageFeatureUtxorpc,
				},
				OptionalFeatures: []plugin.OptionalStorageFeature{{
					Feature:   plugin.StorageFeatureDatumIndex,
					ConfigKey: "datumIndex",
				}},
			},
		},
		func() ProviderConfig {
			return ProviderConfig{Port: 9090, Host: defaultListenHost}
		},
		func(_ context.Context, cfg ProviderConfig, deps ProviderDependencies) (*Utxorpc, plugin.Instance, error) {
			tls, err := cfg.TLS.Resolve("plugins.api.utxorpc.config.tls")
			if err != nil {
				return nil, nil, fmt.Errorf("utxorpc: %w", err)
			}
			listenHost := cfg.Host
			if listenHost == "" {
				listenHost = deps.Host
			}
			server := NewUtxorpc(UtxorpcConfig{
				Listen: deps.Listen,
				Logger: deps.Logger, EventBus: deps.EventBus,
				LedgerState: deps.LedgerState, Mempool: deps.Mempool,
				QueryDatabase: deps.QueryDatabase,
				Host:          listenHost, Port: cfg.Port,
				TLS:                tls,
				MaxRequestBody:     cfg.MaxRequestBody,
				CORSAllowedOrigins: deps.CORSAllowedOrigins,
			})
			return server, server, nil
		},
	)
}
