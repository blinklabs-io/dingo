// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package ouroboros

import (
	"fmt"
	"math/big"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	dingleios "github.com/blinklabs-io/dingo/ledger/leios"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// drainVotes delivers everything queued for connKey and returns the votes.
func drainVotes(
	t *testing.T,
	log *leiosForgedEBLog,
	connKey string,
) []lcommon.LeiosPrototypeVote {
	t.Helper()
	var votes []lcommon.LeiosPrototypeVote
	for range 10 * leiosEBLogMaxEntries {
		entry, _ := log.next(connKey)
		if entry == nil {
			return votes
		}
		require.NoError(t, entry.deliveryError)
		if entry.vote != nil {
			votes = append(votes, *entry.vote)
		}
		log.complete(connKey, nil, true)
	}
	require.FailNow(t, "log did not drain")
	return nil
}

// newAnnouncedVoteLog returns a log with connKey registered and the
// ranking block of slot announced to it.
func newAnnouncedVoteLog(
	t *testing.T,
	connKey string,
	slot uint64,
) (*leiosForgedEBLog, lcommon.Blake2b256) {
	t.Helper()
	log := newLeiosForgedEBLog()
	log.registerConn(connKey, nil, nil)
	raw, rbHash := testVoteAnnouncement(t, slot)
	log.append(leiosForgedEBEntry{
		announcement: raw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	require.Empty(t, drainVotes(t, log, connKey))
	return log, rbHash
}

// voteRelayProvider backs a VoteManager with a committee of equal pools and a
// slot clock on which every vote window is open.
type voteRelayProvider struct {
	pools map[string]uint64
	keys  map[string]*lcommon.LeiosKey
	onset time.Time
	slot  uint64
}

func (p *voteRelayProvider) GetStakeDistribution(
	uint64,
) (map[string]uint64, uint64, error) {
	var total uint64
	for _, stake := range p.pools {
		total += stake
	}
	return p.pools, total, nil
}

func (p *voteRelayProvider) GetLeiosKeys(
	uint64,
	[]string,
) (map[string]*lcommon.LeiosKey, error) {
	return p.keys, nil
}

func (p *voteRelayProvider) CurrentEpoch() uint64 { return 0 }

func (p *voteRelayProvider) EpochForSlot(
	uint64,
) (uint64, error) {
	return 0, nil
}

func (p *voteRelayProvider) CurrentOrTipSlot() uint64 { return p.slot }

func (p *voteRelayProvider) SlotToTime(uint64) (time.Time, error) {
	return p.onset, nil
}

func (p *voteRelayProvider) LeiosCommitteeSize(uint64) (uint16, error) {
	return uint16(len(p.pools)), nil // #nosec G115 -- a few test pools
}

func (p *voteRelayProvider) LeiosQuorumThreshold(uint64) (*big.Rat, error) {
	return big.NewRat(1, 1), nil
}

func (p *voteRelayProvider) LeiosVotingParameters(
	uint64,
) (time.Duration, time.Duration, error) {
	return time.Second, 4 * time.Second, nil
}

// newVoteRelay returns a running vote manager, composed with an Ouroboros the
// way the node does it so that accepted peer votes are relayed, and one valid
// vote for rbHash from each of its committee's seats, in voter id order. Vote
// windows open three seconds after onset.
func newVoteRelay(
	t *testing.T,
	slot uint64,
	rbHash lcommon.Blake2b256,
	onset time.Time,
	seats int,
) (
	*dingleios.VoteManager,
	*event.EventBus,
	*Ouroboros,
	[]lcommon.LeiosPrototypeVote,
) {
	t.Helper()
	provider := &voteRelayProvider{
		pools: make(map[string]uint64),
		keys:  make(map[string]*lcommon.LeiosKey),
		onset: onset,
		slot:  slot,
	}
	// Voter ids follow the pool hash, as every stake is equal.
	votes := make([]lcommon.LeiosPrototypeVote, seats)
	for i := range votes {
		key, err := dingleios.ParseVoteSigningKey(fmt.Sprintf("%064x", i+1))
		require.NoError(t, err)
		proof, err := dingleios.SignLeiosKeyProofOfPossession(key)
		require.NoError(t, err)
		pool := fmt.Sprintf("%056x", i+1)
		provider.pools[pool] = 10
		provider.keys[pool] = &lcommon.LeiosKey{
			PublicKey: key.PublicKeyBytes(), PossessionProof: proof,
		}
		sig, err := dingleios.SignVote(
			key, dingleios.PrototypeVoteMessageBytes(rbHash),
		)
		require.NoError(t, err)
		votes[i] = lcommon.LeiosPrototypeVote{
			AnnouncingRbHash: rbHash,
			VoterId:          uint64(i), // #nosec G115 -- small index
			VoteSignature:    sig,
		}
	}
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	mgr, err := dingleios.NewVoteManager(dingleios.VoteManagerConfig{
		EventBus:             bus,
		StakeProvider:        provider,
		EpochProvider:        provider,
		ParamsProvider:       provider,
		KeyProvider:          provider,
		SlotProvider:         provider,
		VotingParamsProvider: provider,
	})
	require.NoError(t, err)
	require.NoError(t, mgr.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, mgr.Stop()) })

	o := &Ouroboros{leiosEBLog: newLeiosForgedEBLog()}
	bus.SubscribeFunc(
		dingleios.VoteReceivedEventType,
		func(evt event.Event) {
			received := evt.Data.(dingleios.VoteReceivedEvent)
			o.EnqueueLeiosPrototypeVoteFromPeer(
				received.Vote, received.OriginConnKey, received.RelayUntil,
			)
		},
	)
	return mgr, bus, o, votes
}

// A header that leaves the chain and comes back lets the vote manager accept
// its votes again. A connection already sent a seat's vote must not be sent
// it twice, while everything else still reaches every connection.
func TestLeiosVoteNotRepeatedAfterHeaderReadmission(t *testing.T) {
	t.Parallel()
	const slot = 7
	raw, rbHash := testVoteAnnouncement(t, slot)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(raw)
	require.NoError(t, err)
	ebHash, _, ok := header.LeiosAnnouncement()
	require.True(t, ok)
	before := ocommon.NewPoint(slot-1, make([]byte, 32))

	for name, evt := range map[string]event.Event{
		"header invalidation": event.NewEvent(
			chain.ChainHeaderEventType,
			chain.ChainHeaderInvalidationEvent{
				Point:    ocommon.NewPoint(slot, make([]byte, 32)),
				RbHashes: []lcommon.Blake2b256{rbHash},
				Reason:   chain.HeaderInvalidationQueueCleared,
			},
		),
		"rollback": event.NewEvent(
			chain.ChainUpdateEventType,
			chain.ChainRollbackEvent{Point: before},
		),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				mgr, bus, o, votes := newVoteRelay(
					t, slot, rbHash, time.Now().Add(-4*time.Second), 3,
				)
				accept := func(conn string, vote lcommon.LeiosPrototypeVote) {
					require.NoError(t, mgr.HandlePrototypeVote(conn, vote))
					synctest.Wait()
					require.Len(t, mgr.VotesByIds([]lcommon.LeiosVoteId{{
						SlotNo: slot, VoterId: vote.VoterId,
					}}), 1, "the vote manager accepts the vote")
				}

				o.leiosEBLog.registerConn("c1", nil, nil)
				o.leiosEBLog.append(leiosForgedEBEntry{
					announcement: raw,
					expiresAt:    time.Now().Add(time.Minute),
				})
				mgr.ObserveAnnouncement(slot, rbHash, ebHash)
				accept("origin", votes[0])
				require.Equal(t, votes[:1], drainVotes(t, o.leiosEBLog, "c1"))

				bus.Publish(evt.Type, evt)
				synctest.Wait()
				require.Empty(t, mgr.VotesByIds([]lcommon.LeiosVoteId{{
					SlotNo: slot, VoterId: 0,
				}}), "the vote left with its header")
				mgr.ObserveAnnouncement(slot, rbHash, ebHash)

				o.leiosEBLog.registerConn("c2", nil, nil)
				accept("origin", votes[0])
				accept("origin", votes[1])
				accept("c2", votes[2])
				require.Equal(
					t, votes[1:], drainVotes(t, o.leiosEBLog, "c1"),
					"c1 already has the first seat's vote",
				)
				require.Equal(
					t, votes[:2], drainVotes(t, o.leiosEBLog, "c2"),
					"c2 has none of them, and sent the third itself",
				)
			})
		})
	}
}

// One seat has one vote per slot, so a vote for the ranking block that
// replaced another in the same slot is a repeat too.
func TestLeiosVoteNotRepeatedForCompetingRankingBlock(t *testing.T) {
	t.Parallel()
	log, first := newAnnouncedVoteLog(t, "peer", 7)
	raw := testDijkstraAnnouncementHeaderRawFor(
		t, 7, lcommon.NewBlake2b256([]byte("competing-eb")), 1234,
	)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(raw)
	require.NoError(t, err)
	second := header.Hash()
	require.NotEqual(t, first, second)
	nextRaw, nextSlot := testVoteAnnouncement(t, 8)
	for _, announcement := range [][]byte{raw, nextRaw} {
		log.append(leiosForgedEBEntry{
			announcement: announcement,
			expiresAt:    time.Now().Add(time.Minute),
		})
	}

	for _, vote := range []*lcommon.LeiosPrototypeVote{
		testVoteFor(first, 1),
		testVoteFor(second, 1),
		testVoteFor(second, 2),
		testVoteFor(nextSlot, 1),
	} {
		log.append(leiosForgedEBEntry{vote: vote})
	}
	require.Equal(t, []lcommon.LeiosPrototypeVote{
		*testVoteFor(first, 1),
		*testVoteFor(second, 2),
		*testVoteFor(nextSlot, 1),
	}, drainVotes(t, log, "peer"))
}

// A send that fails was not made, so the same vote is retried; one that
// succeeded is not.
func TestLeiosVoteRetriedAfterFailedSend(t *testing.T) {
	t.Parallel()
	log, rbHash := newAnnouncedVoteLog(t, "peer", 7)
	vote := testVoteFor(rbHash, 1)
	log.append(leiosForgedEBEntry{vote: vote})
	entry, _ := log.next("peer")
	require.NotNil(t, entry)
	log.complete("peer", nil, false)
	require.Equal(
		t, []lcommon.LeiosPrototypeVote{*vote}, drainVotes(t, log, "peer"),
	)
	require.Empty(t, log.retries)

	log.append(leiosForgedEBEntry{vote: vote})
	require.Empty(t, drainVotes(t, log, "peer"))
}

// The log can evict a vote while it is being sent. The send still completes,
// so the vote counts as sent.
func TestLeiosVoteEvictedInFlightIsNotRepeated(t *testing.T) {
	t.Parallel()
	log, rbHash := newAnnouncedVoteLog(t, "peer", 7)
	vote := testVoteFor(rbHash, 1)
	log.append(leiosForgedEBEntry{vote: vote})
	entry, _ := log.next("peer")
	require.NotNil(t, entry)
	for voter := range uint64(leiosEBLogMaxVoteEntries) {
		log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, voter+2)})
	}
	require.False(t, log.ownsReservation("peer", nil), "entry was evicted")
	log.complete("peer", nil, true)

	log.append(leiosForgedEBEntry{vote: vote})
	for _, sent := range drainVotes(t, log, "peer") {
		require.NotEqual(t, vote.VoterId, sent.VoterId)
	}
}

// The seats sent on a connection are forgotten with the announcements that
// allow sending them, and with the connection.
func TestLeiosSentVotesAreForgotten(t *testing.T) {
	t.Parallel()
	log, expiring := newAnnouncedVoteLog(t, "peer", 7)
	liveRaw, live := testVoteAnnouncement(t, 8)
	log.append(leiosForgedEBEntry{
		announcement: liveRaw,
		expiresAt:    time.Now().Add(time.Hour),
	})
	log.append(leiosForgedEBEntry{vote: testVoteFor(expiring, 1)})
	log.append(leiosForgedEBEntry{vote: testVoteFor(live, 1)})
	require.Len(t, drainVotes(t, log, "peer"), 2)
	require.Len(t, log.sentVotes["peer"], 2)

	log.announcedRbs["peer"][expiring] = leiosAnnouncedRb{
		slot: 7, expiry: time.Now().Add(-time.Second),
	}
	// A vote for the expired announcement can no longer be sent at all, so
	// forgetting its seat cannot let a repeat through.
	log.append(leiosForgedEBEntry{vote: testVoteFor(expiring, 1)})
	log.append(leiosForgedEBEntry{vote: testVoteFor(live, 1)})
	require.Empty(t, drainVotes(t, log, "peer"))
	require.Len(t, log.sentVotes["peer"], 1)
	require.Contains(t, log.sentVotes["peer"], uint64(8))

	log.mu.Lock()
	log.removeConnLocked("peer")
	log.mu.Unlock()
	require.Empty(t, log.sentVotes)
}
