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

package peergov

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIsLocalRootAddr(t *testing.T) {
	t.Parallel()
	f := newUsageFixture(t)
	f.seed("44.0.6.1:3001", "local-root-0", PeerSourceTopologyLocalRoot)
	f.seed("44.0.6.2:3001", "", PeerSourceP2PGossip)
	f.seed("[2001:db8:6::1]:3001", "local-root-1", PeerSourceTopologyLocalRoot)

	tcp := func(ip string, port int) net.Addr {
		return &net.TCPAddr{IP: net.ParseIP(ip), Port: port}
	}
	require.True(t, f.pg.IsLocalRootAddr(tcp("44.0.6.1", 51234)),
		"a local root connects from an ephemeral port")
	require.True(t, f.pg.IsLocalRootAddr(tcp("2001:db8:6::1", 51234)))
	require.False(t, f.pg.IsLocalRootAddr(tcp("44.0.6.2", 51234)),
		"a non-root peer is not a local root")
	require.False(t, f.pg.IsLocalRootAddr(tcp("44.0.6.3", 51234)),
		"an unknown address is not a local root")
	require.False(t, f.pg.IsLocalRootAddr(tcp("2001:db8:6::2", 51234)),
		"another host in a local root's /64 is not a local root")
	require.False(t, f.pg.IsLocalRootAddr(&net.UnixAddr{Name: "x", Net: "unix"}))
	require.False(t, f.pg.IsLocalRootAddr(nil))
}
