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
	"net"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
)

// BlockfrostConfig holds configuration for the Blockfrost
// API server.
type BlockfrostConfig struct {
	// Listen acquires the listening socket. Nil uses net.Listen.
	// Successful calls transfer ownership to the server.
	Listen func(string, string) (net.Listener, error)
	// ListenAddress is the address to listen on.
	// Defaults to "127.0.0.1:3000".
	ListenAddress string
	// MaxConcurrentMutations bounds transaction submission and evaluation
	// work across the server. Zero (the default) is unlimited.
	MaxConcurrentMutations uint
	// MaxConcurrentMutationsPerClient bounds transaction submission and
	// evaluation work from one remote address. Zero (the default) is
	// unlimited.
	MaxConcurrentMutationsPerClient uint
	// MaxConcurrentPoolLists bounds the pool list and retiring pool list
	// requests across the server. Zero (the default) is unlimited.
	MaxConcurrentPoolLists uint
	// MaxConcurrentPoolListsPerClient bounds those requests from one remote
	// address. Zero (the default) is unlimited.
	MaxConcurrentPoolListsPerClient uint
	// MaxRequestBodyBytes bounds a request body: a transaction submission or
	// an evaluation request. Zero is unlimited; the provider default is
	// DefaultMaxRequestBodyBytes.
	MaxRequestBodyBytes int64
	// CORSAllowedOrigins configures Access-Control-Allow-Origin.
	// Empty disables CORS.
	CORSAllowedOrigins []string
	TLS                apiconfig.EffectiveTLS
}
