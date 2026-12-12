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
	"fmt"
	"log/slog"
	"net"
	"strconv"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
	"github.com/blinklabs-io/dingo/internal/apilistener"
	"github.com/blinklabs-io/dingo/plugin"
)

// ProviderConfig is the Ogmios API plugin's listener configuration.
type ProviderConfig struct {
	Port uint                `yaml:"port"`
	TLS  apiconfig.TLSPolicy `yaml:"tls"`
	// MaxRequestBytes bounds one request, an HTTP body or a WebSocket
	// message. The default is DefaultMaxRequestBytes and zero is unlimited.
	MaxRequestBytes int64 `yaml:"maxRequestBytes"`
}

// DefaultMaxRequestBytes is the default request bound: 16 MiB. The largest
// legitimate request is evaluateTransaction with additionalUtxo. A
// transaction is at most 16384 bytes (the mainnet maxTxSize), so 32 KiB as
// hex, and at 36 bytes per input it spends or references at most 455 UTxOs.
// Each is under 16 KiB of JSON (a value is at most 5000 bytes, at most three
// times that as JSON), and reference scripts add at most 200 KiB of script,
// 400 KiB as hex. That totals about 7.5 MiB; the default doubles it.
const DefaultMaxRequestBytes int64 = 16 << 20

// ProviderDependencies are supplied by node composition.
type ProviderDependencies struct {
	Host               string
	Logger             *slog.Logger
	CORSAllowedOrigins []string
	Listen             func(network, address string) (net.Listener, error)
	// Mempool admits submitted transactions. Nil leaves submission
	// answering an internal error.
	Mempool Mempool
	// Ledger evaluates transactions. Nil leaves evaluation answering an
	// internal error.
	Ledger Ledger
	// MempoolMonitor supplies mempool snapshots. Nil leaves acquireMempool
	// answering an internal error.
	MempoolMonitor MempoolMonitor
	// Chain supplies chain cursors. Nil leaves chain synchronization
	// answering an internal error.
	Chain ChainSource
}

// RegisterProvider registers the built-in Ogmios transport.
func RegisterProvider(host *plugin.Host) error {
	return plugin.Register(
		host,
		plugin.Descriptor{
			Capability:  plugin.CapabilityAPIOgmios,
			Name:        "builtin",
			Description: "built-in Ogmios v7 JSON-RPC transport",
			Storage: plugin.StorageRequirements{
				Tier:     plugin.StorageTierCore,
				Features: []plugin.StorageFeature{plugin.StorageFeatureOgmios},
			},
		},
		func() ProviderConfig {
			return ProviderConfig{MaxRequestBytes: DefaultMaxRequestBytes}
		},
		func(
			_ context.Context,
			cfg ProviderConfig,
			deps ProviderDependencies,
		) (*Server, plugin.Instance, error) {
			tls, err := cfg.TLS.Resolve("plugins.api.ogmios.config.tls")
			if err != nil {
				return nil, nil, fmt.Errorf("ogmios: %w", err)
			}
			server := &Server{
				listener: apilistener.NewWithListenerFactory(
					"Ogmios API", deps.Logger, deps.Listen,
				),
				address: net.JoinHostPort(
					deps.Host,
					strconv.FormatUint(uint64(cfg.Port), 10),
				),
				tls:             tls,
				origins:         deps.CORSAllowedOrigins,
				maxRequestBytes: cfg.MaxRequestBytes,
				newSession: newSessionFactory(
					&txSubmission{mempool: deps.Mempool, ledger: deps.Ledger},
					deps.MempoolMonitor,
					deps.Chain,
				),
			}
			return server, server, nil
		},
	)
}

// newSessionFactory returns the constructor for a connection's session. The
// transaction submission methods keep no state, so sessions share them; each
// session holds its own mempool snapshot and chain cursor.
func newSessionFactory(
	txs *txSubmission,
	mempool MempoolMonitor,
	chain ChainSource,
) func() session {
	return func() session {
		methods := make(map[string]rpcMethod)
		protocols := make(map[string]string)
		txs.register(methods, protocols)
		monitor := &txMonitor{source: mempool}
		monitor.register(methods, protocols)
		sync := &chainSync{source: chain}
		sync.register(methods, protocols)
		return session{
			methods:   methods,
			protocols: protocols,
			release: func() {
				monitor.release()
				sync.release()
			},
			admit:         sync.admit,
			finished:      sync.finished,
			websocketOnly: chainSyncMethods,
		}
	}
}
