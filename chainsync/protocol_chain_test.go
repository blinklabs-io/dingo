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

// The verified point has to survive the eviction of its header, and only while
// the client's chain is still known to pass through it.
func TestClientVerifiedPoint(t *testing.T) {
	t.Parallel()
	point := func(slot uint64, hash byte) ocommon.Point {
		return ocommon.NewPoint(slot, []byte{hash})
	}
	connId := ouroboros.ConnectionId{
		LocalAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4001},
	}
	verified := point(120, 2)
	// Each case starts from a client that intersected at 100, delivered 120,
	// which was verified, and then 140, 160 and 180, of which the newest two
	// are retained.
	for _, tc := range []struct {
		name string
		move func(*State, ClientSessionToken)
		want ocommon.Point
	}{
		{
			name: "its header is evicted",
			move: func(*State, ClientSessionToken) {},
			want: verified,
		},
		{
			name: "rollback to a retained descendant",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientProtocolPoint(connId, session, point(160, 4))
			},
			want: verified,
		},
		{
			name: "rollback to the evicted point itself",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientProtocolPoint(connId, session, verified)
			},
			want: verified,
		},
		{
			name: "rollback below it",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientProtocolPoint(connId, session, point(100, 1))
			},
		},
		{
			name: "rollback to another block in its slot",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientProtocolPoint(connId, session, point(120, 9))
			},
		},
		{
			name: "jump to an evicted descendant",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientProtocolPoint(connId, session, point(140, 3))
			},
		},
		{
			name: "jump to another block in a retained slot",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientProtocolPoint(connId, session, point(160, 9))
			},
		},
		{
			name: "rollback to the origin",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientProtocolPoint(
					connId, session, ocommon.NewPointOrigin(),
				)
			},
		},
		{
			name: "a newer point is verified",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientVerifiedPoint(connId, session, point(180, 5))
			},
			want: point(180, 5),
		},
		{
			name: "an older point is verified",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientVerifiedPoint(connId, session, point(100, 1))
			},
			want: verified,
		},
		{
			name: "an older point is verified after a rollback to it",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientProtocolPoint(connId, session, point(100, 1))
				s.RecordClientVerifiedPoint(connId, session, point(100, 1))
			},
			want: point(100, 1),
		},
		{
			name: "the origin is not a verifiable point",
			move: func(s *State, session ClientSessionToken) {
				s.RecordClientVerifiedPoint(
					connId, session, ocommon.NewPointOrigin(),
				)
			},
			want: verified,
		},
		{
			name: "the connection is replaced",
			move: func(s *State, session ClientSessionToken) {
				s.RemoveClientConnId(connId)
				require.True(t, s.AddClientConnId(connId))
				s.RecordClientVerifiedPoint(connId, session, verified)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			state := NewStateWithConfig(nil, nil, DefaultConfig())
			_, ok := state.ClientVerifiedPoint(connId)
			require.False(t, ok, "an untracked client has no verified point")
			require.True(t, state.AddClientConnId(connId))
			session := state.ClientSession(connId)
			state.RecordClientProtocolPoint(connId, session, point(100, 1))
			_, ok = state.ClientVerifiedPoint(connId)
			require.False(t, ok, "a delivered point is not verified by itself")
			state.RecordClientRollForward(
				connId, session, verified, 7, false, 2,
			)
			recorded := point(120, 2)
			state.RecordClientVerifiedPoint(connId, session, recorded)
			recorded.Hash[0] = 9
			for i, slot := range []uint64{140, 160, 180} {
				state.RecordClientRollForward(
					connId, session, point(slot, byte(3+i)), 7, false, 2,
				)
			}
			require.False(
				t, state.ClientProtocolChainContains(connId, verified),
			)

			tc.move(state, session)

			got, ok := state.ClientVerifiedPoint(connId)
			require.Equal(t, len(tc.want.Hash) > 0, ok)
			require.Equal(t, tc.want, got)
			if ok {
				got.Hash[0] = 9
				again, _ := state.ClientVerifiedPoint(connId)
				require.Equal(t, tc.want, again)
			}
		})
	}
}
