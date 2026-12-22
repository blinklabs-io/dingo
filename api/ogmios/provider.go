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
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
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
	// message. The default is DefaultMaxRequestBytes, zero is unlimited and a
	// negative value is rejected.
	MaxRequestBytes int64 `yaml:"maxRequestBytes"`
	// MaxQueuedRequests and MaxQueuedBytes bound the requests a WebSocket
	// connection holds for one mini-protocol while that protocol's worker is
	// busy, by count and by total size. A connection that exceeds either
	// bound is closed with status 1008. A request that finds none waiting is
	// always held, so a single request larger than MaxQueuedBytes is bounded
	// only by MaxRequestBytes. Zero, the default, is unlimited and a negative
	// value is rejected.
	MaxQueuedRequests int   `yaml:"maxQueuedRequests"`
	MaxQueuedBytes    int64 `yaml:"maxQueuedBytes"`
}

// DefaultMaxRequestBytes is the default request bound: 32 MiB. The largest
// legitimate request is evaluateTransaction with additionalUtxo describing
// every UTxO the transaction spends or references. A transaction is at most
// 16384 bytes (the mainnet maxTxSize), so at 36 bytes per input it names at
// most 455 UTxOs. Each of those outputs was created by a transaction of at
// most 16384 bytes, and its JSON is at most about two and a half times its
// CBOR: an inline datum or script doubles as hex, and a value of at most 5000
// bytes (maxValSize) grows a little more. At about 33 KB per UTxO a request
// reaches about 14 MiB, and the default is more than twice that.
const DefaultMaxRequestBytes int64 = 32 << 20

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
	// LedgerState opens ledger states for the queryLedgerState methods. Nil
	// leaves them answering an internal error.
	LedgerState LedgerStateSource
	// Genesis holds the genesis configurations that
	// queryNetwork/genesisConfiguration answers with. Nil leaves it answering
	// an internal error.
	Genesis GenesisSource
	// NetworkMagic identifies the network GET /health names.
	NetworkMagic uint32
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
			if cfg.MaxRequestBytes < 0 {
				return nil, nil, errors.New(
					"ogmios: plugins.api.ogmios.config.maxRequestBytes must not be negative",
				)
			}
			if cfg.MaxQueuedRequests < 0 {
				return nil, nil, errors.New(
					"ogmios: plugins.api.ogmios.config.maxQueuedRequests must not be negative",
				)
			}
			if cfg.MaxQueuedBytes < 0 {
				return nil, nil, errors.New(
					"ogmios: plugins.api.ogmios.config.maxQueuedBytes must not be negative",
				)
			}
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
				tls:               tls,
				origins:           deps.CORSAllowedOrigins,
				maxRequestBytes:   cfg.MaxRequestBytes,
				maxQueuedRequests: cfg.MaxQueuedRequests,
				maxQueuedBytes:    cfg.MaxQueuedBytes,
				health: newHealth(
					deps.Chain, deps.LedgerState, deps.NetworkMagic,
				),
				newSession: newSessionFactory(
					&txSubmission{mempool: deps.Mempool, ledger: deps.Ledger},
					deps.MempoolMonitor,
					deps.Chain,
					deps.LedgerState,
					deps.Genesis,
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
	ledgerStates LedgerStateSource,
	genesis GenesisSource,
) func() session {
	return func() session {
		methods := make(map[string]rpcMethod)
		protocols := make(map[string]string)
		txs.register(methods, protocols)
		monitor := &txMonitor{source: mempool}
		monitor.register(methods, protocols)
		sync := &chainSync{source: chain}
		sync.register(methods, protocols)
		states := &ledgerState{source: ledgerStates, genesis: genesis}
		states.register(methods, protocols)
		return session{
			methods:   methods,
			protocols: protocols,
			release: func() {
				monitor.release()
				sync.release()
				states.release()
			},
			admit:    sync.admit,
			finished: sync.finished,
			websocketOnly: append(
				slices.Clone(chainSyncMethods), ledgerStateHeldMethods...,
			),
		}
	}
}
