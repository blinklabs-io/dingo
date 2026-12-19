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
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBoundLoopbackKeepsTheAddressHeldUntilHandedOver(t *testing.T) {
	t.Parallel()

	addr, listen := BoundLoopback(t)

	// Nothing else can bind the address while the helper holds it; a released
	// port would let this succeed.
	other, err := net.Listen("tcp", addr)
	if err == nil {
		_ = other.Close()
	}
	require.Error(t, err, "the address must stay bound before the handoff")

	ln, err := listen("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	require.Equal(t, addr, ln.Addr().String())

	// A later call, such as a restart, binds normally.
	again, err := listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, again.Close())
}

func TestBoundLoopbackRefusesAForeignAddress(t *testing.T) {
	t.Parallel()

	_, listen := BoundLoopback(t)
	_, err := listen("tcp", "127.0.0.1:1")
	require.ErrorContains(t, err, "bound listener is tcp")
}
