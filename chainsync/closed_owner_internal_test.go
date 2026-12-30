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

package chainsync

import (
	"runtime"
	"testing"

	"github.com/blinklabs-io/gouroboros/connection"
	"github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

// TestClosedOwnerRecordDropsCollectedServers checks that the record stays
// bounded by the servers still alive. Its size is not observable through the
// exported methods, so this test is inside the package.
func TestClosedOwnerRecordDropsCollectedServers(t *testing.T) {
	t.Parallel()

	s := NewStateWithConfig(nil, nil, DefaultConfig())
	var connId connection.ConnectionId
	s.RemoveClientOwner(
		connId, ochainsync.NewServer(protocol.ProtocolOptions{}, nil))
	runtime.GC()

	live := ochainsync.NewServer(protocol.ProtocolOptions{}, nil)
	s.RemoveClientOwner(connId, live)

	s.Lock()
	defer s.Unlock()
	if got := len(s.closedOwners); got != 1 {
		t.Fatalf("closed-owner record holds %d entries, want only the live one", got)
	}
	runtime.KeepAlive(live)
}
