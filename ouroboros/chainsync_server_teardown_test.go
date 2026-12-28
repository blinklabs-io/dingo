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

package ouroboros

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	csmock "github.com/blinklabs-io/ouroboros-mock/chainsync"
	"github.com/stretchr/testify/require"
)

// gatedTipLedger holds a server callback in Tip, before it registers client
// state, until release is closed.
type gatedTipLedger struct {
	sdkchain.Ledger
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (l *gatedTipLedger) Tip() sdkchain.Tip {
	l.once.Do(func() { close(l.entered) })
	<-l.release
	return l.Ledger.Tip()
}

func TestChainsyncServerCallbackAcrossTeardownKeepsNoClient(t *testing.T) {
	t.Parallel()

	for name, send := range map[string]func(*csmock.Harness) error{
		"RequestNext": func(h *csmock.Harness) error {
			return h.RequestNext()
		},
		"FindIntersect": func(h *csmock.Harness) error {
			return h.FindIntersect(
				[]ocommon.Point{ocommon.NewPointOrigin()})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			gate := &gatedTipLedger{
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			f := newChainsyncServerFixture(t, csmock.ModeNtC)
			// No request has been sent, so no callback reads chainLedger yet.
			gate.Ledger = f.o.chainLedger
			f.o.chainLedger = gate
			release := sync.OnceFunc(func() { close(gate.release) })
			t.Cleanup(release)
			connId := f.conn.Id()
			server := f.h.Server()

			require.NoError(t, send(f.h))
			testutil.RequireReceive(
				t, gate.entered, 10*time.Second, "callback runs")
			require.NoError(t, f.h.Disconnect())
			testutil.RequireReceive(
				t, f.closedCh, 10*time.Second, "watcher publishes the close")
			// The chain-sync part of Node.handleConnManagerClosedOwner.
			f.o.chainsyncState.RemoveClientOwner(connId, server)

			release()
			ctx, cancel := context.WithTimeout(
				context.Background(), 10*time.Second)
			defer cancel()
			// Returns after the callback has returned.
			require.NoError(t, f.conn.Close(ctx))

			_, leaked := f.o.chainsyncState.LookupClient(connId)
			require.False(t, leaked,
				"client state registered after the connection's cleanup")
		})
	}
}
