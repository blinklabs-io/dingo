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
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	gouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/protocol"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosnotify "github.com/blinklabs-io/gouroboros/protocol/leiosnotify"
	"github.com/stretchr/testify/require"
)

// votePeer is a downstream peer that requests its next notification one round
// trip after it received the last one. It runs in a synctest bubble.
type votePeer struct {
	o        *Ouroboros
	ctx      oleiosnotify.CallbackContext
	key      string
	messages [][]lcommon.LeiosPrototypeVote
	lastAt   time.Time
}

func newVotePeer(t *testing.T, o *Ouroboros) *votePeer {
	t.Helper()
	server := oleiosnotify.NewServer(protocol.ProtocolOptions{}, nil)
	t.Cleanup(func() { _ = server.Stop(context.Background()) })
	connectionDone := make(chan any)
	t.Cleanup(func() { close(connectionDone) })
	connId := gouroboros.ConnectionId{
		LocalAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3002},
	}
	p := &votePeer{
		o: o,
		ctx: oleiosnotify.CallbackContext{
			Server:             server,
			ConnectionId:       connId,
			ConnectionDoneChan: connectionDone,
		},
		key: leiosConnectionIdString(connId),
	}
	o.leiosEBLog.registerConn(p.key, server, nil)
	return p
}

func (p *votePeer) read(roundTrip time.Duration) {
	go func() {
		for {
			msg, err := p.o.leiosnotifyServerRequestNext(p.ctx)
			if msg == nil || err != nil {
				return
			}
			if offer, ok := msg.(*oleiosnotify.MsgVotesOffer); ok {
				p.messages = append(p.messages, offer.PrototypeVotes)
				p.lastAt = time.Now()
			}
			p.o.leiosnotifyServerResponseSent(p.ctx, msg, nil)
			time.Sleep(roundTrip)
		}
	}()
}

// The votes held for a window are released together when it opens. All of them
// reach a peer that has not even read their announcement yet.
func TestLeiosHeldVoteBurstReachesPeer(t *testing.T) {
	t.Parallel()
	const (
		slot  = 7
		seats = 2 * leiosEBLogMaxTransientEntries
	)
	raw, rbHash := testVoteAnnouncement(t, slot)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(raw)
	require.NoError(t, err)
	ebHash, _, ok := header.LeiosAnnouncement()
	require.True(t, ok)
	synctest.Test(t, func(t *testing.T) {
		const untilOpen = time.Second
		mgr, _, o, votes := newVoteRelay(
			t, slot, rbHash, time.Now().Add(untilOpen-3*time.Second), seats,
		)
		peer := newVotePeer(t, o)
		o.leiosEBLog.append(leiosForgedEBEntry{
			announcement: raw,
			expiresAt:    time.Now().Add(time.Minute),
		})
		mgr.ObserveAnnouncement(slot, rbHash, ebHash)
		for _, vote := range votes {
			require.NoError(t, mgr.HandlePrototypeVote("origin", vote))
		}
		synctest.Wait()
		require.Zero(t, o.LeiosVoteEnqueueCount(), "votes are held")
		time.Sleep(untilOpen)
		synctest.Wait()
		require.Equal(t, uint64(seats), o.LeiosVoteEnqueueCount())

		// The server sends an announcement only once it holds the endorser
		// block, so take it from the log directly.
		entry, _ := o.leiosEBLog.nextWhileConnected(
			peer.key, peer.ctx.Server, nil,
		)
		require.NotNil(t, entry)
		require.Equal(t, raw, entry.announcement)
		o.leiosEBLog.complete(peer.key, peer.ctx.Server, true)

		peer.read(time.Millisecond)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, votes, slices.Concat(peer.messages...))
	})
}

// A committee of Preview's size reaches a distant peer well inside the vote
// period, and a peer that was not reading still gets all of it, behind the
// announcement.
func TestLeiosCommitteeVoteBurstIsBatched(t *testing.T) {
	t.Parallel()
	const seats = 600
	raw, rbHash := testVoteAnnouncement(t, 7)
	synctest.Test(t, func(t *testing.T) {
		o := &Ouroboros{leiosEBLog: newLeiosForgedEBLog()}
		o.leiosEBLog.registerConn("slow", nil, nil)
		o.leiosEBLog.append(leiosForgedEBEntry{
			announcement: raw,
			expiresAt:    time.Now().Add(time.Minute),
		})
		peer := newVotePeer(t, o)
		o.leiosEBLog.mu.Lock()
		delete(o.leiosEBLog.backfillUntil, peer.key)
		o.leiosEBLog.cursors[peer.key] = o.leiosEBLog.tail
		o.leiosEBLog.mu.Unlock()
		markLeiosRbAnnounced(o.leiosEBLog, peer.key, rbHash)

		var votes []lcommon.LeiosPrototypeVote
		for voter := range uint64(seats) {
			vote := testVoteFor(rbHash, voter)
			votes = append(votes, *vote)
			o.EnqueueLeiosPrototypeVote(*vote, time.Time{})
		}
		start := time.Now()
		peer.read(100 * time.Millisecond)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Equal(t, votes, slices.Concat(peer.messages...))
		for _, message := range peer.messages {
			require.LessOrEqual(t, len(message), leiosNotifyMaxVotesPerMessage)
		}
		require.Less(t, peer.lastAt.Sub(start), 4*time.Second)

		got, announced := drainVoteOrder(t, o.leiosEBLog, "slow")
		require.Equal(t, []lcommon.Blake2b256{rbHash}, announced)
		require.Equal(t, votes, got)
	})
}

// A vote is not sent once it is so old that the peer would disconnect, however
// late the peer comes to read it.
func TestLeiosStaleVotesAreNotSent(t *testing.T) {
	t.Parallel()
	raw, rbHash := testVoteAnnouncement(t, 7)
	newLog := func() *Ouroboros {
		o := &Ouroboros{leiosEBLog: newLeiosForgedEBLog()}
		o.leiosEBLog.registerConn("peer", nil, nil)
		o.leiosEBLog.append(leiosForgedEBEntry{
			announcement: raw,
			expiresAt:    time.Now().Add(leiosNotifyRelayAnnouncementAge),
		})
		return o
	}
	enqueue := func(o *Ouroboros, voters ...uint64) {
		for _, voter := range voters {
			o.EnqueueLeiosPrototypeVote(
				*testVoteFor(rbHash, voter), time.Time{},
			)
		}
	}
	drain := func(t *testing.T, o *Ouroboros, connKey string) []uint64 {
		t.Helper()
		votes, announced := drainVoteOrder(t, o.leiosEBLog, connKey)
		require.Equal(t, []lcommon.Blake2b256{rbHash}, announced)
		require.Empty(t, o.leiosEBLog.retries)
		return voterIds(votes)
	}
	t.Run("late first request", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			o := newLog()
			enqueue(o, 1, 2)
			time.Sleep(2 * time.Minute)
			enqueue(o, 3)
			require.Equal(t, []uint64{3}, drain(t, o, "peer"))
		})
	})
	t.Run("retry on a new connection", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			o := newLog()
			enqueue(o, 1, 2)
			entry, _ := o.leiosEBLog.next("peer")
			require.NotEmpty(t, entry.announcement)
			o.leiosEBLog.complete("peer", nil, true)
			require.Equal(
				t, []uint64{1, 2}, reserveVoteBatch(t, o.leiosEBLog, "peer"),
			)
			o.leiosEBLog.removeConn("peer")
			time.Sleep(2 * time.Minute)
			o.leiosEBLog.registerConn("again", nil, nil)
			enqueue(o, 3)
			require.Equal(t, []uint64{3}, drain(t, o, "again"))
		})
	})
	t.Run("behind a fresh vote", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			log, rbHash := newAnnouncedVoteLog(t, "peer", 7)
			for voter, age := range []time.Duration{0, time.Minute, 0} {
				log.append(leiosForgedEBEntry{
					vote: testVoteFor(
						rbHash, uint64(voter), // #nosec G115 -- small index
					),
					expiresAt: time.Now().Add(leiosNotifyRelayVoteAge - age),
				})
			}
			require.Equal(t, []uint64{0, 2}, reserveVoteBatch(t, log, "peer"))
		})
	})
}

func TestLeiosVoteLogIsBounded(t *testing.T) {
	t.Parallel()
	log := newLeiosForgedEBLog()
	log.registerConn("idle", nil, nil)
	raw, rbHash := testVoteAnnouncement(t, 7)
	log.append(leiosForgedEBEntry{
		announcement: raw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	const extra = 10
	for voter := range uint64(leiosEBLogMaxVoteEntries + extra) {
		log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, voter)})
	}
	require.Equal(t, 1, log.announcementCount)
	require.Equal(t, leiosEBLogMaxVoteEntries, log.voteCount)
	require.Len(t, log.items, leiosEBLogMaxVoteEntries+1)

	votes, announced := drainVoteOrder(t, log, "idle")
	require.Equal(t, []lcommon.Blake2b256{rbHash}, announced)
	require.Len(t, votes, leiosEBLogMaxVoteEntries)
	require.Equal(t, uint64(extra), votes[0].VoterId, "the oldest are evicted")
	require.Zero(t, log.voteCount)

	log.removeConn("idle")
	require.Zero(t, log.voteCount)
	require.Equal(t, 1, log.announcementCount, "still relayable")
}

// newVoteBatchLog queues votes that may share a message with votes that this
// peer must not be sent and with one behind an announcement, and returns the
// voter ids the peer is owed.
func newVoteBatchLog(
	t *testing.T,
) (log *leiosForgedEBLog, rbHash lcommon.Blake2b256, owed []uint64) {
	t.Helper()
	log, rbHash = newAnnouncedVoteLog(t, "peer", 7)
	_, competing := testVoteAnnouncement(t, 8)
	log.announcedRbs["peer"][competing] = leiosAnnouncedRb{
		slot: 7, expiry: time.Now().Add(time.Hour),
	}
	_, unannounced := testVoteAnnouncement(t, 9)
	later, _ := testVoteAnnouncement(t, 10)
	for _, entry := range []leiosForgedEBEntry{
		{vote: testVoteFor(rbHash, 1)},
		{vote: testVoteFor(rbHash, 2), excludeConnKey: "peer"},
		{vote: testVoteFor(competing, 1)},
		{vote: testVoteFor(unannounced, 3)},
		{vote: testVoteFor(rbHash, 4)},
		{vote: testVoteFor(rbHash, 5)},
		{announcement: later, expiresAt: time.Now().Add(time.Minute)},
		{vote: testVoteFor(rbHash, 6)},
	} {
		log.append(entry)
	}
	return log, rbHash, []uint64{1, 4, 5, 6}
}

func reserveVoteBatch(
	t *testing.T,
	log *leiosForgedEBLog,
	connKey string,
) []uint64 {
	t.Helper()
	entry, _ := log.next(connKey)
	require.NotNil(t, entry)
	require.NotNil(t, entry.vote)
	return append(
		[]uint64{entry.vote.VoterId},
		voterIds(log.reserveFollowingVotes(connKey, nil))...,
	)
}

func voterIds(votes []lcommon.LeiosPrototypeVote) []uint64 {
	var ids []uint64
	for _, vote := range votes {
		ids = append(ids, vote.VoterId)
	}
	return ids
}

func TestLeiosVoteBatchSkipsVotesNotOwed(t *testing.T) {
	t.Parallel()
	log, _, owed := newVoteBatchLog(t)
	require.Equal(t, owed[:3], reserveVoteBatch(t, log, "peer"))
	entry, _ := log.next("peer")
	require.Nil(t, entry, "the whole batch is in flight")
	log.complete("peer", nil, true)
	require.Equal(t, owed[3:], voterIds(drainVotes(t, log, "peer")))
	require.Empty(t, log.retries)
}

func TestLeiosFailedVoteBatchIsRedelivered(t *testing.T) {
	t.Parallel()
	t.Run("same connection", func(t *testing.T) {
		t.Parallel()
		log, _, owed := newVoteBatchLog(t)
		require.Equal(t, owed[:3], reserveVoteBatch(t, log, "peer"))
		log.complete("peer", nil, false)
		// The retry can itself fail, and is owed only once.
		require.Equal(t, owed[:3], reserveVoteBatch(t, log, "peer"))
		log.complete("peer", nil, false)
		require.Equal(t, owed, voterIds(drainVotes(t, log, "peer")))
		require.Empty(t, log.retries)
	})
	t.Run("reconnect", func(t *testing.T) {
		t.Parallel()
		log, rbHash, owed := newVoteBatchLog(t)
		require.Equal(t, owed[:3], reserveVoteBatch(t, log, "peer"))
		log.removeConn("peer")
		log.registerConn("again", nil, nil)
		markLeiosRbAnnounced(log, "again", rbHash)
		votes := voterIds(drainVotes(t, log, "again"))
		require.Subset(t, votes, owed)
		require.Empty(t, log.retries)
	})
}

// A seat is released when its vote is known not to have been sent, even if the
// log dropped the vote in the meantime; otherwise the connection would never
// be sent the seat's vote when it is queued again.
func TestLeiosEvictedUnsentVoteIsNotTakenForSent(t *testing.T) {
	t.Parallel()
	for name, evict := range map[string]func(
		*leiosForgedEBLog, lcommon.Blake2b256,
	){
		"vote bound": func(log *leiosForgedEBLog, rbHash lcommon.Blake2b256) {
			for voter := range uint64(leiosEBLogMaxVoteEntries) {
				log.append(leiosForgedEBEntry{
					vote: testVoteFor(rbHash, 100+voter),
				})
			}
		},
		"part of the delivery": func(
			log *leiosForgedEBLog, rbHash lcommon.Blake2b256,
		) {
			for voter := range uint64(leiosEBLogMaxVoteEntries - 1) {
				log.append(leiosForgedEBEntry{
					vote: testVoteFor(rbHash, 100+voter),
				})
			}
		},
		"size cap": func(log *leiosForgedEBLog, _ lcommon.Blake2b256) {
			for slot := range uint64(leiosEBLogMaxEntries + 1) {
				point := ocommon.NewPoint(slot, []byte("offer"))
				log.append(leiosForgedEBEntry{point: &point})
			}
		},
	} {
		for outcome, finish := range map[string]func(*leiosForgedEBLog){
			"send failed": func(log *leiosForgedEBLog) {
				log.complete("peer", nil, false)
			},
			"not sent": func(log *leiosForgedEBLog) {
				log.discardReservation("peer", nil)
			},
		} {
			t.Run(name+"/"+outcome, func(t *testing.T) {
				t.Parallel()
				log, rbHash := newAnnouncedVoteLog(t, "peer", 7)
				log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 1)})
				log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 2)})
				require.Equal(
					t, []uint64{1, 2}, reserveVoteBatch(t, log, "peer"),
				)
				index := log.reservations["peer"].index
				evict(log, rbHash)
				require.False(t, log.retainedLocked(index), "vote 1 is gone")
				finish(log)
				require.Empty(t, log.sentVotes["peer"][7])

				log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 1)})
				require.Contains(
					t, voterIds(drainVotes(t, log, "peer")), uint64(1),
				)
				require.Empty(t, log.retries)
			})
		}
	}
}

// A batch stays in flight while any of its votes is retained, and none of its
// votes is repeated once it was sent.
func TestLeiosEvictedBatchDeliveredIsNotRepeated(t *testing.T) {
	t.Parallel()
	log, rbHash := newAnnouncedVoteLog(t, "peer", 7)
	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 1)})
	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 2)})
	require.Equal(t, []uint64{1, 2}, reserveVoteBatch(t, log, "peer"))
	for voter := range uint64(leiosEBLogMaxVoteEntries - 1) {
		log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 100+voter)})
	}
	_, reserved := log.reservations["peer"]
	require.True(t, reserved, "vote 2 keeps the reservation in flight")
	entry, _ := log.next("peer")
	require.Nil(t, entry, "the delivery is still in flight")
	log.complete("peer", nil, true)

	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 1)})
	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 2)})
	votes := voterIds(drainVotes(t, log, "peer"))
	require.NotContains(t, votes, uint64(1))
	require.NotContains(t, votes, uint64(2))
}
