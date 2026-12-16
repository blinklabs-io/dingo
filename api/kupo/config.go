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
	"net"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
)

// Config holds resolved Kupo-compatible HTTP listener configuration.
type Config struct {
	// Listen acquires the listening socket. Nil uses net.Listen.
	// Successful calls transfer ownership to the server.
	Listen             func(string, string) (net.Listener, error)
	ListenAddress      string
	CORSAllowedOrigins []string
	TLS                apiconfig.EffectiveTLS
	// MaxRequestBodyBytes bounds a request body. Zero or less is unlimited;
	// the provider default is DefaultMaxRequestBodyBytes.
	MaxRequestBodyBytes int64
}
