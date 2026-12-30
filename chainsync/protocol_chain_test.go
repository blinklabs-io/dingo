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

func TestClientProtocolChainReaches(t *testing.T) {
	t.Parallel()
	point := func(slot uint64, hash byte) ocommon.Point {
		return ocommon.NewPoint(slot, []byte{hash})
	}
	state := NewStateWithConfig(nil, nil, DefaultConfig())
	connId := ouroboros.ConnectionId{
		LocalAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4001},
	}
	require.False(t, state.ClientProtocolChainReaches(connId, point(10, 1)),
		"an untracked client has no chain")
	require.True(t, state.AddClientConnId(connId))
	require.False(t, state.ClientProtocolChainReaches(connId, point(10, 1)),
		"a client that has sent nothing has no chain")

	session := state.ClientSession(connId)
	state.RecordClientProtocolPoint(connId, session, point(100, 1))
	for i, slot := range []uint64{120, 140, 160} {
		state.RecordClientRollForward(
			connId, session, point(slot, byte(2+i)), 7, false, 10,
		)
	}
	for _, tc := range []struct {
		name  string
		point ocommon.Point
		want  bool
	}{
		{"below the history", point(90, 9), true},
		{"oldest entry", point(100, 1), true},
		{"other block at the oldest slot", point(100, 9), false},
		{"delivered header", point(140, 3), true},
		{"other block at a delivered slot", point(140, 9), false},
		{"slot the chain skips", point(130, 9), false},
		{"newest header", point(160, 4), true},
		{"not reached yet", point(170, 9), false},
	} {
		require.Equal(t, tc.want,
			state.ClientProtocolChainReaches(connId, tc.point), tc.name)
	}

	state.RecordClientProtocolPoint(connId, session, point(120, 2))
	require.False(t, state.ClientProtocolChainReaches(connId, point(140, 3)),
		"a rolled back block is no longer on the chain")
}
