// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package leios

import (
	"context"
	"errors"
	"fmt"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

func (m *VoteManager) cancelVotingRoundLocked() {
	if m.votingRoundCancel != nil {
		m.votingRoundCancel()
	}
	m.votingRoundCtx = nil
	m.votingRoundCancel = nil
}

// VoteValidationContext scopes speculative transaction validation to the
// current local voting round. Required certificate and ledger application
// validation must use their caller's context instead.
func (m *VoteManager) VoteValidationContext(
	parent context.Context,
	slot uint64,
	rbHash lcommon.Blake2b256,
) (context.Context, context.CancelFunc, error) {
	epoch, err := m.epochProvider.EpochForSlot(slot)
	if err != nil {
		return nil, nil, err
	}
	slotTimes, ok := m.slotProvider.(SlotTimeProvider)
	if !ok || m.votingParamsProvider == nil {
		return nil, nil, errors.New("leios voting timing unavailable")
	}
	hdr, vote, err := m.votingParamsProvider.LeiosVotingParameters(epoch)
	if err != nil {
		return nil, nil, err
	}
	if hdr <= 0 || vote <= 0 {
		return nil, nil, errors.New("invalid Leios voting periods")
	}
	start, err := slotTimes.SlotToTime(slot)
	if err != nil {
		return nil, nil, err
	}
	deadline := start.Add(3 * hdr).Add(vote)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.running || slot < m.votingRoundFloor ||
		slot != m.latestRbSlot || rbHash != m.latestRbHash {
		return nil, nil, fmt.Errorf("obsolete Leios voting round: %w",
			context.Canceled)
	}
	if !time.Now().Before(deadline) {
		return nil, nil, context.DeadlineExceeded
	}
	if m.votingRoundCtx == nil {
		m.votingRoundCtx, m.votingRoundCancel = context.WithCancel(
			context.Background(),
		)
	}
	ctx, cancel := context.WithDeadline(parent, deadline)
	stop := context.AfterFunc(m.votingRoundCtx, cancel)
	return ctx, func() { stop(); cancel() }, nil
}

// voteWindowMaxEntries bounds the vote windows kept for window-end
// accounting, open and ended together. Windows are opened only for
// announcements armed from authenticated headers before their deadline, and
// an ended window is kept no longer than voteStoreTTL, so the bound is far
// above what the chain can produce; when it is full a new announcement opens
// no window and is accounted for only by the emission path, as before.
const voteWindowMaxEntries = announcementArrivalMaxEntries

// voteWindowRecord tracks the local vote decision for one announcement whose
// vote window was still open when it was armed. CIP-164 gives every such
// announcement one outcome by the end of its window: a vote, or a reason not
// to vote. Emission records a reason on every path it reaches, but it is only
// reached once the endorser block validates; when validation never publishes
// (the block is never acquired, or its validation is cancelled, superseded or
// finds its parent unavailable), the window's end records the reason instead,
// as the Haskell node's vote rounds do when their window closes
// (Ouroboros.Consensus.Leios.Voting, windowEnded/endedReason).
type voteWindowRecord struct {
	id        uint64
	slot      uint64
	ebHash    lcommon.Blake2b256
	lifecycle uint64
	// headerDeadline is the slot onset plus L_hdr, and deadline the end of
	// the vote period, onset plus 3*L_hdr plus L_vote.
	headerDeadline time.Time
	deadline       time.Time
	timer          *time.Timer
	// decided is set once an emission attempt reached an outcome -- a vote
	// or a counted reason -- for this announcement, or once the window ended.
	decided bool
	// endedAt is when the window's end was processed; the record is kept
	// until voteStoreTTL after it so a late attempt can be recognized.
	endedAt time.Time
	// countedAtEnd marks a window whose end counted the reason, so a later
	// emission attempt, which can no longer vote, does not count a second
	// one for the same announcement.
	countedAtEnd bool
}

// voteWindowTiming is the resolved CIP-164 timing of one announcement.
type voteWindowTiming struct {
	// opens is when votes may first be cast, the slot onset plus 3*L_hdr.
	opens          time.Time
	headerDeadline time.Time
	// deadline ends the vote period, L_vote after opens.
	deadline time.Time
}

// resolveVoteWindow returns the timing of an announcement whose vote window
// is still open at now. It reads no protocol parameters for a slot that
// began voteStoreTTL or more ago: the vote store keeps nothing that old, and
// catch-up replays every announcement through here.
//
// Once the window has ended the result is false but still carries its timing,
// or the slot's onset throughout for a slot too old to read parameters for. A
// zero opening means the timing could not be resolved.
func (m *VoteManager) resolveVoteWindow(
	slot, epoch uint64,
	now time.Time,
) (voteWindowTiming, bool) {
	if m.votingParamsProvider == nil {
		return voteWindowTiming{}, false
	}
	slotTimes, ok := m.slotProvider.(SlotTimeProvider)
	if !ok {
		return voteWindowTiming{}, false
	}
	start, err := slotTimes.SlotToTime(slot)
	if err != nil {
		return voteWindowTiming{}, false
	}
	if now.Sub(start) >= voteStoreTTL {
		return voteWindowTiming{
			opens: start, headerDeadline: start, deadline: start,
		}, false
	}
	hdr, vote, err := m.votingParamsProvider.LeiosVotingParameters(epoch)
	if err != nil || hdr <= 0 || vote <= 0 {
		return voteWindowTiming{}, false
	}
	opens := start.Add(3 * hdr)
	deadline := opens.Add(vote)
	return voteWindowTiming{
		opens:          opens,
		headerDeadline: start.Add(hdr),
		deadline:       deadline,
	}, now.Before(deadline)
}

// openVoteWindowLocked arms the window-end accounting of an announcement.
// Re-observing the announcement keeps its window. Callers must hold mu.
func (m *VoteManager) openVoteWindowLocked(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	timing voteWindowTiming,
) {
	if !m.running {
		return
	}
	if _, ok := m.voteWindows[rbHash]; ok {
		return
	}
	if len(m.voteWindows) >= voteWindowMaxEntries {
		m.logger.Debug(
			"leios vote window capacity exhausted, not tracking announcement",
			"slot", record.slot,
			"announcing_rb_hash", rbHash.String(),
		)
		return
	}
	m.nextVoteTimer++
	id := m.nextVoteTimer
	m.voteWindows[rbHash] = &voteWindowRecord{
		id:             id,
		slot:           record.slot,
		ebHash:         record.ebHash,
		lifecycle:      m.lifecycle,
		headerDeadline: timing.headerDeadline,
		deadline:       timing.deadline,
		// The delay is taken now, not from when the announcement was
		// stamped seen, so the parameter lookup and the wait for mu do not
		// move the window's end past its deadline.
		timer: time.AfterFunc(time.Until(timing.deadline), func() {
			m.closeVoteWindow(rbHash, id)
		}),
	}
}

// decideVoteWindow records that an emission attempt for the announcement
// reached an outcome. An attempt that only armed the timer for the window's
// opening has not: that timer's attempt will.
func (m *VoteManager) decideVoteWindow(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
	lifecycle uint64,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, pending := m.scheduledVotes[rbHash]; pending {
		return
	}
	window, ok := m.voteWindows[rbHash]
	if ok && window.lifecycle == lifecycle &&
		window.slot == record.slot && window.ebHash == record.ebHash {
		window.decided = true
	}
}

// voteWindowCountedAtEnd reports whether the announcement's window has ended
// with a counted reason.
func (m *VoteManager) voteWindowCountedAtEnd(
	rbHash lcommon.Blake2b256,
	record announcementRecord,
) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	window, ok := m.voteWindows[rbHash]
	return ok && window != nil && window.countedAtEnd &&
		window.slot == record.slot && window.ebHash == record.ebHash
}

// closeVoteWindow ends an announcement's vote window and counts why no vote
// was emitted, unless an emission attempt already reached an outcome. It
// takes localEmissionMu so an attempt in progress finishes, and records its
// outcome, first.
func (m *VoteManager) closeVoteWindow(rbHash lcommon.Blake2b256, id uint64) {
	m.localEmissionMu.Lock()
	defer m.localEmissionMu.Unlock()
	m.mu.Lock()
	window, ok := m.voteWindows[rbHash]
	if !ok || window.id != id || !window.endedAt.IsZero() {
		m.mu.Unlock()
		return
	}
	window.timer = nil
	window.endedAt = time.Now()
	reason := ""
	if !window.decided {
		reason = m.voteWindowEndReasonLocked(rbHash, window)
		window.decided = true
		window.countedAtEnd = reason != ""
	}
	slot, ebHash := window.slot, window.ebHash
	m.mu.Unlock()
	if reason == "" {
		return
	}
	m.noteVoteNotEmitted(reason)
	m.logger.Debug(
		"leios vote window ended without a local vote",
		"reason", reason,
		"slot", slot,
		"announcing_rb_hash", rbHash.String(),
		"endorser_block_hash", ebHash.String(),
	)
}

// voteWindowEndReasonLocked names why an announcement no emission attempt
// decided ends its window without a vote. It applies the emission path's
// checks in that path's first-match order, against the state at the
// window's end, and stops short of the committee lookup: an announcement
// whose endorser block validated is counted as validation_deadline or
// too_late, as emission would count it after the deadline, and one that
// reaches the end of its window with no validation result for its endorser
// block is counted as not_validated at that same point, before emission
// asks for seats. Callers must hold mu.
func (m *VoteManager) voteWindowEndReasonLocked(
	rbHash lcommon.Blake2b256,
	window *voteWindowRecord,
) string {
	record, ok := m.announcements[rbHash]
	if !ok || record.slot != window.slot || record.ebHash != window.ebHash {
		// Rolled back, or pruned, before the window ended.
		return voteNotEmittedSuperseded
	}
	if _, voted := m.votedAnnouncements[rbHash]; voted {
		return ""
	}
	if m.localVoteRoundConcludedLocked(record.slot, rbHash) {
		return voteNotEmittedRoundConcluded
	}
	poolBound := len(m.votingPool) != 0 && m.votingKey != nil
	if !poolBound && len(m.votingKeys) == 0 {
		return voteNotEmittedNoKey
	}
	if record.arrivedAt.IsZero() {
		return voteNotEmittedTimingUnavailable
	}
	if record.arrivedAt.After(window.headerDeadline) {
		return voteNotEmittedLateHeader
	}
	if m.rbEquivocatedLocked(record.slot, record.issuer) {
		return voteNotEmittedRbEquivocation
	}
	if record.slot < m.votingRoundFloor ||
		record.slot != m.latestRbSlot || rbHash != m.latestRbHash {
		return voteNotEmittedNotLatestRb
	}
	if validated, ok := m.validatedAnnouncements[rbHash]; ok &&
		validated.ebHash == window.ebHash {
		// The endorser block validated, but no emission attempt ran
		// before the window ended -- one was queued behind another local
		// emission. Count it as that attempt would after the deadline
		// (localVoteChainReasonLocked, localVoteReadiness).
		if !validated.seenAt.Before(window.deadline) {
			return voteNotEmittedValidationDeadline
		}
		return voteNotEmittedTooLate
	}
	return voteNotEmittedNotValidated
}

// stopVoteWindowsLocked cancels every window's accounting. Callers must hold
// mu.
func (m *VoteManager) stopVoteWindowsLocked() {
	for _, window := range m.voteWindows {
		if window.timer != nil {
			window.timer.Stop()
		}
	}
	m.voteWindows = make(map[lcommon.Blake2b256]*voteWindowRecord)
}

// pruneVoteWindowsLocked drops windows that ended voteStoreTTL or more
// before now. An open window past that age lost its timer, which cannot
// happen while the manager runs; it is dropped too. Callers must hold mu.
func (m *VoteManager) pruneVoteWindowsLocked(cutoff time.Time) {
	for rbHash, window := range m.voteWindows {
		ended := !window.endedAt.IsZero() && window.endedAt.Before(cutoff)
		if ended || window.deadline.Before(cutoff) {
			if window.timer != nil {
				window.timer.Stop()
			}
			delete(m.voteWindows, rbHash)
		}
	}
}
