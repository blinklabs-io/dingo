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

	"github.com/blinklabs-io/dingo/topology"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/dns/dnsmessage"
)

func tcpAddr(ip string, port int) net.Addr {
	return &net.TCPAddr{IP: net.ParseIP(ip), Port: port}
}

func localRootTopology(addresses ...string) *topology.TopologyConfig {
	points := make([]topology.TopologyConfigP2PAccessPoint, 0, len(addresses))
	for _, address := range addresses {
		points = append(points, topology.TopologyConfigP2PAccessPoint{
			Address: address,
			Port:    3001,
		})
	}
	return &topology.TopologyConfig{
		LocalRoots: []topology.TopologyConfigP2PLocalRoot{
			{AccessPoints: points, Valency: uint(len(points))},
		},
	}
}

func TestIsLocalRootAddr(t *testing.T) {
	t.Parallel()
	f := newUsageFixture(t)
	f.pg.LoadTopologyConfig(localRootTopology("44.0.6.1", "2001:db8:6::1"))
	f.seed("44.0.6.2:3001", "", PeerSourceP2PGossip)

	require.True(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.6.1", 51234)),
		"a local root connects from an ephemeral port")
	require.True(t, f.pg.IsLocalRootAddr(tcpAddr("2001:db8:6::1", 51234)))
	require.False(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.6.2", 51234)),
		"a non-root peer is not a local root")
	require.False(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.6.3", 51234)),
		"an unknown address is not a local root")
	require.False(t, f.pg.IsLocalRootAddr(tcpAddr("2001:db8:6::2", 51234)),
		"another host in a local root's /64 is not a local root")
	require.False(t, f.pg.IsLocalRootAddr(&net.UnixAddr{Name: "x", Net: "unix"}))
	require.False(t, f.pg.IsLocalRootAddr(nil))
}

// A local root configured by name may connect from any address its name
// resolves to, not only the first record seen at topology load.
//
// Not t.Parallel: usePeerDNS replaces the process-wide net.DefaultResolver.
func TestIsLocalRootAddrHostnameAllRecords(t *testing.T) {
	dns := usePeerDNS(t)
	dns.setAddresses(
		"root.local.test",
		net.ParseIP("44.0.7.1"),
		net.ParseIP("44.0.7.2"),
		net.ParseIP("2001:db8:7::1"),
	)
	f := newUsageFixture(t)
	f.pg.LoadTopologyConfig(localRootTopology("root.local.test"))

	require.True(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.7.1", 51234)))
	require.True(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.7.2", 51234)),
		"a later A record is a local root")
	require.True(t, f.pg.IsLocalRootAddr(tcpAddr("2001:db8:7::1", 51234)),
		"an AAAA record is a local root")
	require.False(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.7.3", 51234)))
}

// A name that fails to resolve at topology load becomes exempt once a later
// refresh resolves it, and a refresh that fails keeps the last addresses.
//
// Not t.Parallel: usePeerDNS replaces the process-wide net.DefaultResolver.
func TestIsLocalRootAddrHostnameRefresh(t *testing.T) {
	dns := usePeerDNS(t)
	f := newUsageFixture(t)
	f.pg.LoadTopologyConfig(localRootTopology("late.local.test"))
	require.False(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.8.1", 51234)),
		"an unresolved name exempts nothing")

	dns.setAddresses("late.local.test", net.ParseIP("44.0.8.1"))
	f.pg.refreshLocalRootAddrs(t.Context())
	require.True(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.8.1", 51234)),
		"DNS recovery must take effect on refresh")

	dns.setAddresses("late.local.test", net.ParseIP("44.0.8.2"))
	f.pg.refreshLocalRootAddrs(t.Context())
	require.False(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.8.1", 51234)),
		"an address the name no longer resolves to is dropped")
	require.True(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.8.2", 51234)))

	dns.setAddresses("late.local.test")
	f.pg.refreshLocalRootAddrs(t.Context())
	require.True(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.8.2", 51234)),
		"a failed lookup keeps the last resolved addresses")
}

// The accept path asks IsLocalRootAddr for every inbound connection, so it
// must answer from the resolved set without any DNS lookup.
//
// Not t.Parallel: usePeerDNS replaces the process-wide net.DefaultResolver.
func TestIsLocalRootAddrDoesNotResolve(t *testing.T) {
	dns := usePeerDNS(t)
	dns.setAddresses("root.local.test", net.ParseIP("44.0.9.1"))
	f := newUsageFixture(t)
	f.pg.LoadTopologyConfig(localRootTopology("root.local.test"))
	before := dns.count(dnsmessage.TypeA) + dns.count(dnsmessage.TypeAAAA)
	require.NotZero(t, before)

	for range 10 {
		require.True(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.9.1", 51234)))
		require.False(t, f.pg.IsLocalRootAddr(tcpAddr("44.0.9.2", 51234)))
	}
	require.Equal(t, before,
		dns.count(dnsmessage.TypeA)+dns.count(dnsmessage.TypeAAAA))
}
