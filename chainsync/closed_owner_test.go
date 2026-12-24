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

package chainsync_test

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"weak"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/gouroboros/connection"
	"github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// memoryChainProvider hands out real iterators over an empty in-memory chain,
// so a test can tell whether an iterator was cancelled.
type memoryChainProvider struct {
	chain *chain.Chain
}

func (p memoryChainProvider) GetChainFromPoint(
	point ocommon.Point,
	inclusive bool,
) (*chain.ChainIterator, error) {
	return p.chain.FromPoint(point, inclusive)
}

func (memoryChainProvider) StabilityWindow() uint64 { return 0 }

func newTestServer() *ochainsync.Server {
	return ochainsync.NewServer(protocol.ProtocolOptions{}, nil)
}

// TestClosedOwnerRegistersNothing checks that a server which has been cleaned
// up can no longer register, and that its refused calls leave the state and
// ownership another server holds under the same connection ID alone.
func TestClosedOwnerRegistersNothing(t *testing.T) {
	t.Parallel()

	for name, register := range map[string]func(
		*chainsync.State,
		connection.ConnectionId,
		*ochainsync.Server,
	) (*chainsync.ChainsyncClientState, error){
		"AddClient": func(
			s *chainsync.State,
			connId connection.ConnectionId,
			owner *ochainsync.Server,
		) (*chainsync.ChainsyncClientState, error) {
			return s.AddClient(connId, ocommon.NewPointOrigin(), owner)
		},
		"ResetClient": func(
			s *chainsync.State,
			connId connection.ConnectionId,
			owner *ochainsync.Server,
		) (*chainsync.ChainsyncClientState, error) {
			return s.ResetClient(connId, ocommon.NewPointOrigin(), owner)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				chainManager, err := chain.NewManager(
					context.Background(), nil, nil)
				require.NoError(t, err)
				s := chainsync.NewStateWithConfig(
					nil,
					memoryChainProvider{chain: chainManager.PrimaryChain()},
					chainsync.DefaultConfig(),
				)
				connId := newTestConnId(1)
				closed, live := newTestServer(), newTestServer()
				// Cancel any iterator left, so a failed assertion is reported
				// rather than deadlocking the bubble.
				defer s.RemoveClient(connId)

				// Cleanup of a server that never registered still records it.
				s.RemoveClientOwner(connId, closed)

				got, err := register(s, connId, closed)
				require.Error(t, err)
				require.Nil(t, got)
				_, found := s.LookupClient(connId)
				require.False(t, found, "a closed server must register nothing")

				// Another server's entry under the same ID is left as it is. A
				// blocking read at the tip returns only if its iterator is
				// cancelled.
				entry, err := s.AddClient(connId, ocommon.NewPointOrigin(), live)
				require.NoError(t, err)
				read := make(chan error, 1)
				go func() {
					_, err := entry.ChainIter.Next(true)
					read <- err
				}()
				synctest.Wait()

				got, err = register(s, connId, closed)
				require.Error(t, err)
				require.Nil(t, got)
				kept, err := s.AddClient(connId, ocommon.NewPointOrigin())
				require.NoError(t, err)
				require.Same(t, entry, kept)
				synctest.Wait()
				require.Empty(t, read,
					"the live server's iterator must not be cancelled")

				// Ownership is still the live server's: only its cleanup
				// removes the entry.
				s.RemoveClientOwner(connId, newTestServer())
				_, found = s.LookupClient(connId)
				require.True(t, found)
				s.RemoveClientOwner(connId, live)
				_, found = s.LookupClient(connId)
				require.False(t, found)
				require.ErrorIs(t, <-read, context.Canceled)
			})
		})
	}
}

// TestClosedOwnerRecordedBehindCurrentOwner covers a cleanup that arrives after
// another server took the connection ID: it removes nothing, and still records
// the old server.
func TestClosedOwnerRecordedBehindCurrentOwner(t *testing.T) {
	t.Parallel()

	s := chainsync.NewStateWithConfig(
		nil, &mockChainProvider{}, chainsync.DefaultConfig())
	connId := newTestConnId(1)
	old, replacement := newTestServer(), newTestServer()
	_, err := s.AddClient(connId, ocommon.Point{}, replacement)
	require.NoError(t, err)

	s.RemoveClientOwner(connId, old)

	_, err = s.ResetClient(connId, ocommon.Point{}, old)
	require.Error(t, err)
	_, found := s.LookupClient(connId)
	require.True(t, found)
}

// TestClosedOwnerSurvivesAnotherCleanup checks that the record of a cleaned-up
// server which is still alive is kept when another connection is cleaned up.
func TestClosedOwnerSurvivesAnotherCleanup(t *testing.T) {
	t.Parallel()

	s := chainsync.NewStateWithConfig(
		nil, &mockChainProvider{}, chainsync.DefaultConfig())
	conn1, conn2 := newTestConnId(1), newTestConnId(2)
	a, b := newTestServer(), newTestServer()

	s.RemoveClientOwner(conn1, a)
	s.RemoveClientOwner(conn2, b)

	_, err := s.AddClient(conn1, ocommon.Point{}, a)
	require.Error(t, err)
	_, found := s.LookupClient(conn1)
	require.False(t, found)
}

// TestNilOwnerIsNeverRefused covers callers that name no server.
func TestNilOwnerIsNeverRefused(t *testing.T) {
	t.Parallel()

	s := chainsync.NewStateWithConfig(
		nil, &mockChainProvider{}, chainsync.DefaultConfig())
	connId := newTestConnId(1)

	s.RemoveClientOwner(connId, nil)

	_, err := s.AddClient(connId, ocommon.Point{})
	require.NoError(t, err)
	_, err = s.ResetClient(connId, ocommon.Point{}, nil)
	require.NoError(t, err)

	// A nil owner takes no ownership, so any server's cleanup still removes
	// the entry.
	s.RemoveClientOwner(connId, newTestServer())
	_, found := s.LookupClient(connId)
	require.False(t, found)
}

// TestResetClientTakesOwnership checks that a server which is still open owns
// the entry it resets, so only its own cleanup removes it.
func TestResetClientTakesOwnership(t *testing.T) {
	t.Parallel()

	s := chainsync.NewStateWithConfig(
		nil, &mockChainProvider{}, chainsync.DefaultConfig())
	connId := newTestConnId(1)
	owner := newTestServer()
	_, err := s.ResetClient(connId, ocommon.Point{}, owner)
	require.NoError(t, err)

	s.RemoveClientOwner(connId, newTestServer())
	_, found := s.LookupClient(connId)
	require.True(t, found)

	s.RemoveClientOwner(connId, owner)
	_, found = s.LookupClient(connId)
	require.False(t, found)
}

// TestClosedOwnerIsNotRetained checks that the record of a cleaned-up server
// does not keep it alive.
func TestClosedOwnerIsNotRetained(t *testing.T) {
	t.Parallel()

	s := chainsync.NewStateWithConfig(
		nil, &mockChainProvider{}, chainsync.DefaultConfig())
	connId := newTestConnId(1)
	server := newTestServer()
	_, err := s.AddClient(connId, ocommon.Point{}, server)
	require.NoError(t, err)
	collected := weak.Make(server)

	s.RemoveClientOwner(connId, server)
	server = nil
	runtime.GC()

	require.Nil(t, collected.Value(), "State still holds the closed server")
	runtime.KeepAlive(s)
}
