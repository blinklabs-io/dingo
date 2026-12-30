// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package leios

import (
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// voteClockSkew is how long before its vote window opens a peer's vote is
// still accepted. It is the most an honest peer's clock may differ from this
// node's: the Haskell node uses the same allowance, its in-future check's
// ClockSkew, whose default is two seconds
// (Ouroboros.Consensus.MiniProtocol.LeiosNotify.Client.State, checkLeiosVotes).
const voteClockSkew = 2 * time.Second

const (
	// voteLateGrace is how long after a vote's deadline the Haskell node
	// still accepts it. It disconnects a peer whose vote arrives later by its
	// own clock (checkLeiosVotes, ExnLeiosVoteTooLate), and makes no further
	// allowance for clock skew or transmission.
	voteLateGrace = time.Minute
	// voteRelayMargin is how long before that limit a vote stops being sent:
	// the peer's clock may be voteClockSkew ahead of this node's, and the
	// vote still has to reach it.
	voteRelayMargin = voteClockSkew + 3*time.Second
)

// voteRelayUntil returns when a vote stops being relayed, given the end of its
// vote period. The Haskell node counts voteLateGrace from the end of the
// diffusion period, L_diff later (leiosVoteWindow), so leaving L_diff out can
// only stop the relay sooner.
func voteRelayUntil(deadline time.Time) time.Time {
	return deadline.Add(voteLateGrace - voteRelayMargin)
}

var (
	// errVoteTooEarly marks a vote that arrived more than voteClockSkew
	// before votes for its announcement may be cast. No honest peer sends
	// one, so it counts toward the per-connection invalid-vote limit.
	errVoteTooEarly = errors.New("vote arrived before its window opens")
	// errVoteTimingUnavailable marks a vote whose window could not be
	// resolved from this node's own state.
	errVoteTimingUnavailable = errors.New("leios vote timing unavailable")
)

// heldVote is a verified peer vote waiting for its vote window to open, with
// everything needed to accept it then.
type heldVote struct {
	connKey   string
	vote      lcommon.LeiosPrototypeVote
	resolved  resolvedVote
	epoch     uint64
	committee *Committee
	member    CommitteeMember
	tau       *big.Rat
	// relayUntil is when the vote may no longer be relayed, or zero when no
	// vote timing is configured.
	relayUntil time.Time
	// heldBatch is the batch releasing this vote, checked under mu at insert
	// time so cancelling the batch stops an already-dequeued vote too.
	heldBatch *heldVoteBatch
}

// heldVoteBatch holds the early votes of one announcement in arrival order,
// behind a single timer. A batch is live only while heldVotes maps its
// announcement to it, so removing the entry cancels a timer that has already
// fired.
type heldVoteBatch struct {
	slot  uint64
	opens time.Time
	timer *time.Timer
	votes []heldVote
}

// voteTimingConfigured reports whether this manager can resolve vote windows
// at all. Without the providers there is no window to hold votes to.
func (m *VoteManager) voteTimingConfigured() bool {
	_, ok := m.slotProvider.(SlotTimeProvider)
	return ok && m.votingParamsProvider != nil
}

// voteArrivedTooEarly reports whether a vote received at receivedAt is too
// far ahead of its window's opening to have come from an honest peer.
func voteArrivedTooEarly(receivedAt, opens time.Time) bool {
	return receivedAt.Before(opens.Add(-voteClockSkew))
}

func voteTooEarlyError(receivedAt, opens time.Time) error {
	return fmt.Errorf("%w: received %s early",
		errVoteTooEarly, opens.Sub(receivedAt))
}

// retryVoteWindow resolves a vote window that could not be resolved when the
// announcement was armed. It returns the record with the window's timing, and
// keeps that timing for later votes.
func (m *VoteManager) retryVoteWindow(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
) (announcementRecord, error) {
	timing, _ := m.resolveVoteWindow(record.slot, record.epoch, time.Now())
	if timing.opens.IsZero() {
		return record, errVoteTimingUnavailable
	}
	record.votesFrom = timing.opens
	record.relayUntil = voteRelayUntil(timing.deadline)
	m.mu.Lock()
	defer m.mu.Unlock()
	if current, ok := m.announcements[rbHash]; ok &&
		current.slot == record.slot && current.ebHash == record.ebHash {
		current.votesFrom = record.votesFrom
		current.relayUntil = record.relayUntil
		m.announcements[rbHash] = current
	}
	return record, nil
}

// holdVote keeps a verified vote until its window opens at opens, and reports
// false when the window is already open and the caller should accept the vote
// now. The vote is not stored, tallied, served or relayed while held.
//
// Only verified votes are held, at most one per slot and seat (see
// reserveIncomingVoteVerification), and only in the last voteClockSkew before
// the window opens, so the held set is bounded by the committee size times the
// announcements about to open, with one timer per announcement.
//
// A vote whose announcement was dropped, or whose manager stopped, while it
// was being verified is discarded. lifecycle is the one it was received under.
func (m *VoteManager) holdVote(
	vote heldVote,
	opens time.Time,
	lifecycle uint64,
) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	wait := time.Until(opens)
	if wait <= 0 {
		return false
	}
	rbHash := vote.vote.AnnouncingRbHash
	current, ok := m.announcements[rbHash]
	if !ok || current.slot != vote.resolved.slotNo ||
		current.epoch != vote.epoch ||
		current.ebHash != vote.resolved.ebHash ||
		!m.running || m.lifecycle != lifecycle {
		return true
	}
	batch, ok := m.heldVotes[rbHash]
	if !ok {
		batch = &heldVoteBatch{slot: vote.resolved.slotNo, opens: opens}
		batch.timer = time.AfterFunc(wait, func() {
			m.releaseHeldVotes(rbHash, batch)
		})
		m.heldVotes[rbHash] = batch
	}
	vote.heldBatch = batch
	batch.votes = append(batch.votes, vote)
	m.creditVerifiedVoteLocked(vote.resolved)
	return true
}

// heldVoteLocked returns the held vote for a slot and seat. Callers must hold
// mu.
func (m *VoteManager) heldVoteLocked(
	id lcommon.LeiosVoteId,
) (heldVote, bool) {
	for _, batch := range m.heldVotes {
		if batch.slot != id.SlotNo {
			continue
		}
		for _, held := range batch.votes {
			if held.resolved.voterId == id.VoterId {
				return held, true
			}
		}
	}
	return heldVote{}, false
}

// releaseHeldVotes accepts a batch once its window is open. Each vote stays in
// the batch until it is stored, so a copy arriving meanwhile is still
// recognized, and cancelling the batch stops the votes not yet accepted.
func (m *VoteManager) releaseHeldVotes(
	rbHash lcommon.Blake2b256,
	batch *heldVoteBatch,
) {
	for {
		held, ok := m.nextHeldVote(rbHash, batch)
		if !ok {
			return
		}
		m.acceptPeerVote(held)
		m.mu.Lock()
		if m.heldVotes[rbHash] == batch && len(batch.votes) > 0 {
			batch.votes[0] = heldVote{}
			batch.votes = batch.votes[1:]
		}
		m.mu.Unlock()
	}
}

// nextHeldVote returns the oldest vote of a live batch whose window is open.
// It retires an empty batch, and rearms the timer if the wall clock moved back
// before the opening.
func (m *VoteManager) nextHeldVote(
	rbHash lcommon.Blake2b256,
	batch *heldVoteBatch,
) (heldVote, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.heldVotes[rbHash] != batch {
		return heldVote{}, false
	}
	if len(batch.votes) == 0 {
		delete(m.heldVotes, rbHash)
		return heldVote{}, false
	}
	if wait := time.Until(batch.opens); wait > 0 {
		batch.timer.Reset(wait)
		return heldVote{}, false
	}
	return batch.votes[0], true
}

// cancelHeldVotesLocked discards the held votes of an announcement and stops
// their timer. Callers must hold mu.
func (m *VoteManager) cancelHeldVotesLocked(rbHash lcommon.Blake2b256) {
	if batch, ok := m.heldVotes[rbHash]; ok {
		batch.timer.Stop()
		delete(m.heldVotes, rbHash)
	}
}

// acceptPeerVote stores a verified peer vote whose window is open and, when
// it is new, relays it the same way a locally emitted one is diffused.
// insertVote's dedup and equivocation gate means this relays each distinct
// vote once, so a relay forwards it to its other peers instead of stopping it
// at the connection that delivered it, without re-broadcasting a resubmission
// or an equivocation attempt. A vote past its relayUntil is stored, as it can
// still complete a certificate, but not relayed: a peer would disconnect.
func (m *VoteManager) acceptPeerVote(accepted heldVote) bool {
	const verified = true
	if !m.insertVote(
		accepted.connKey,
		accepted.resolved,
		accepted.epoch,
		accepted.committee,
		accepted.member,
		verified,
		accepted.tau,
		accepted.vote.AnnouncingRbHash,
		nil,
		accepted.heldBatch,
	) {
		return false
	}
	if !accepted.relayUntil.IsZero() &&
		!time.Now().Before(accepted.relayUntil) {
		m.logger.Debug(
			"not relaying leios vote received too late",
			"slot", accepted.resolved.slotNo,
			"voter_id", accepted.resolved.voterId,
			"announcing_rb_hash", accepted.vote.AnnouncingRbHash.String(),
		)
		return true
	}
	m.eventBus.Publish(VoteReceivedEventType, event.NewEvent(
		VoteReceivedEventType,
		VoteReceivedEvent{
			Vote:          accepted.vote,
			OriginConnKey: accepted.connKey,
			RelayUntil:    accepted.relayUntil,
		},
	))
	return true
}
