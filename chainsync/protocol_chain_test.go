// Copyright 2025 Blink Labs Software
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

package chainsync

import (
	"net"
	"testing"

	ouroboros "github.com/blinklabs-io/gouroboros"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestClientProtocolChainFrom(t *testing.T) {
	t.Parallel()
	point := func(slot uint64, hash byte) ocommon.Point {
		return ocommon.NewPoint(slot, []byte{hash})
	}
	state := NewStateWithConfig(nil, nil, DefaultConfig())
	connId := ouroboros.ConnectionId{
		LocalAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4001},
	}
	_, ok := state.ClientProtocolChainFrom(connId, 0)
	require.False(t, ok, "an untracked client has no chain")
	require.True(t, state.AddClientConnId(connId))
	_, ok = state.ClientProtocolChainFrom(connId, 0)
	require.False(t, ok, "a client that has sent nothing has no chain")

	session := state.ClientSession(connId)
	state.RecordClientProtocolPoint(connId, session, point(100, 1))
	rollForward := func(slot uint64, hash byte) {
		state.RecordClientRollForward(
			connId, session, point(slot, hash), 7, false, 3,
		)
	}
	rollForward(120, 2)
	rollForward(140, 3)
	check := func(slot uint64, want ocommon.Point) {
		t.Helper()
		got, ok := state.ClientProtocolChainFrom(connId, slot)
		require.True(t, ok)
		require.Equal(t, want, got)
	}
	check(90, point(100, 1))
	check(100, point(100, 1))
	check(101, point(120, 2))
	check(140, point(140, 3))
	_, ok = state.ClientProtocolChainFrom(connId, 141)
	require.False(t, ok, "the client has not reached the slot")

	rollForward(160, 4)
	check(90, point(120, 2))

	got, ok := state.ClientProtocolChainFrom(connId, 120)
	require.True(t, ok)
	got.Hash[0] = 9
	check(120, point(120, 2))

	state.RecordClientProtocolPoint(connId, session, point(120, 2))
	_, ok = state.ClientProtocolChainFrom(connId, 140)
	require.False(t, ok, "a rolled back block is no longer on the chain")

	state.RecordClientProtocolPoint(connId, session, point(110, 8))
	check(90, point(110, 8))
}
