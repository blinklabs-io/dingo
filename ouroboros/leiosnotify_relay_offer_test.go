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
	"errors"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/protocol/leiosnotify"
	"github.com/stretchr/testify/require"
)

const relayLeadTestImmutable = 10_000

type relayLeadFixture struct {
	o   *Ouroboros
	ctx leiosnotify.CallbackContext
}

func newRelayLeadFixture(
	t *testing.T,
	immutable func(context.Context) (uint64, bool, error),
) *relayLeadFixture {
	t.Helper()
	o := newOuroboros(OuroborosConfig{})
	o.leiosImmutableSlot = immutable
	server := leiosnotify.NewServer(protocol.ProtocolOptions{}, nil)
	t.Cleanup(func() { _ = server.Stop(context.Background()) })
	done := make(chan any)
	t.Cleanup(func() { close(done) })
	ctx := leiosnotify.CallbackContext{
		Server: server,
		ConnectionId: gouroboros.ConnectionId{
			LocalAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
			RemoteAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3002},
		},
		ConnectionDoneChan: done,
	}
	o.leiosEBLog.registerConn(
		leiosConnectionIdString(ctx.ConnectionId),
		server,
		nil,
	)
	return &relayLeadFixture{o: o, ctx: ctx}
}

func fixedImmutable(
	slot uint64,
	found bool,
) func(context.Context) (uint64, bool, error) {
	return func(context.Context) (uint64, bool, error) {
		return slot, found, nil
	}
}

func relayLeadPoint(slot uint64, id byte) ocommon.Point {
	hash := make([]byte, lcommon.Blake2b256Size)
	hash[0] = id
	return ocommon.NewPoint(slot, hash)
}

// firstMessage sends one entry followed by a sentinel vote and reports which
// message the first RequestNext returned. The sentinel's ranking block is
// marked announced on the connection, so the vote is never gated and is what a
// suppressed offer yields to.
func (f *relayLeadFixture) firstMessage(
	t *testing.T,
	entry leiosForgedEBEntry,
) protocol.Message {
	t.Helper()
	f.o.leiosEBLog.append(entry)
	sentinel := lcommon.NewBlake2b256([]byte("sentinel"))
	markLeiosRbAnnounced(
		f.o.leiosEBLog,
		leiosConnectionIdString(f.ctx.ConnectionId),
		sentinel,
	)
	f.o.EnqueueLeiosPrototypeVote(lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: sentinel,
		VoterId:          1,
		VoteSignature:    make([]byte, lcommon.LeiosBlsSignatureSize),
	})
	type result struct {
		msg protocol.Message
		err error
	}
	ch := make(chan result, 1)
	go func() {
		msg, err := f.o.leiosnotifyServerRequestNext(f.ctx)
		ch <- result{msg, err}
	}()
	select {
	case r := <-ch:
		require.NoError(t, r.err)
		return r.msg
	case <-time.After(testutil.AsyncWait):
		t.Fatal("request-next did not return")
		return nil
	}
}

func offerEntries(point ocommon.Point) map[string]leiosForgedEBEntry {
	blockPoint := point
	txPoint := point
	return map[string]leiosForgedEBEntry{
		"block offer": {point: &blockPoint, size: 100},
		"txs offer":   {txOffer: &txPoint},
	}
}

// An endorser block is offered whatever its distance above the immutable tip,
// as the reference node does. On a network whose immutable tip trails the
// selection by about 2160 slots, a lead requirement withheld every offer.
func TestLeiosNotifyOffersNotHeldBackByImmutableTip(t *testing.T) {
	t.Parallel()
	const trail = 2160
	lookupFailure := func(context.Context) (uint64, bool, error) {
		return 0, false, errors.New("lookup failed")
	}
	cases := []struct {
		name      string
		immutable func(context.Context) (uint64, bool, error)
		slot      uint64
	}{
		{"at immutable tip", fixedImmutable(relayLeadTestImmutable, true), relayLeadTestImmutable},
		{"one above immutable tip", fixedImmutable(relayLeadTestImmutable, true), relayLeadTestImmutable + 1},
		{"a Musashi trail above", fixedImmutable(relayLeadTestImmutable, true), relayLeadTestImmutable + trail},
		{"no immutable point", fixedImmutable(0, false), 1},
		{"lookup failure", lookupFailure, relayLeadTestImmutable + 1},
		{"no ledger", nil, 1},
	}
	for _, tc := range cases {
		for shape, entry := range offerEntries(relayLeadPoint(tc.slot, 1)) {
			t.Run(tc.name+"/"+shape, func(t *testing.T) {
				t.Parallel()
				f := newRelayLeadFixture(t, tc.immutable)
				msg := f.firstMessage(t, entry)
				_, isVote := msg.(*leiosnotify.MsgVotesOffer)
				require.False(
					t,
					isVote,
					"offer must be sent before the vote, got %T",
					msg,
				)
			})
		}
	}
}
