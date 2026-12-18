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

package testutil

import (
	"fmt"
	"net"
	"sync"
	"testing"
)

// BoundLoopback binds a loopback listener on a kernel-chosen port and returns
// its address with a listen function that hands that socket to a server under
// test. The port is never released between choosing it and serving on it, so
// no other process can take it first.
//
// The first call to listen must ask for the returned address and receives the
// bound listener; it then belongs to the server, which closes it on shutdown.
// A later call, such as a restart on the same address, binds normally. The
// listener is also closed on test cleanup, so a test whose server never starts
// does not leak it.
func BoundLoopback(
	t *testing.T,
) (addr string, listen func(string, string) (net.Listener, error)) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind loopback listener: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	addr = ln.Addr().String()
	var once sync.Once
	return addr, func(network, address string) (net.Listener, error) {
		handed := false
		once.Do(func() { handed = true })
		if !handed {
			return net.Listen(network, address)
		}
		if network != "tcp" || address != addr {
			return nil, fmt.Errorf(
				"bound listener is tcp %s, asked for %s %s",
				addr, network, address,
			)
		}
		return ln, nil
	}
}
