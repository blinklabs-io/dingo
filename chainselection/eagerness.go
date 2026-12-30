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

package chainselection

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"iter"
	"slices"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// ErrEagernessPeerUntracked means the sender is no longer a tracked candidate
// when its header reaches the Limit on Eagerness gate. The caller must discard
// the header.
var ErrEagernessPeerUntracked = errors.New("eagerness peer untracked")

// peerTipsIncludingCandidatesLocked lets admission gates see staged headers
// and ChainSync Jumping records without promoting them into the selectable
// peer set.
func (cs *ChainSelector) peerTipsIncludingCandidatesLocked() iter.Seq2[ouroboros.ConnectionId, *PeerChainTip] {
	return func(yield func(ouroboros.ConnectionId, *PeerChainTip) bool) {
		for connId, committed := range cs.peerTips {
			peerTip := cs.latestPeerTipCandidateLocked(connId)
			if peerTip == nil {
				peerTip = committed
			}
			if !yield(connId, peerTip) {
				return
			}
		}
		for connId := range cs.pendingPeerTipFrontiers {
			peerTip := cs.latestPeerTipCandidateLocked(connId)
			if peerTip == nil {
				continue
			}
			if _, exists := cs.peerTips[connId]; !exists && !yield(connId, peerTip) {
				return
			}
		}
		for connId := range cs.jumpRecords {
			peerTip := cs.jumpCandidateLocked(connId)
			if peerTip != nil && !yield(connId, peerTip) {
				return
			}
		}
	}
}

func (cs *ChainSelector) admissionPeerTipLocked(connId ouroboros.ConnectionId) (*PeerChainTip, bool) {
	if peerTip := cs.latestPeerTipCandidateLocked(connId); peerTip != nil {
		return peerTip, true
	}
	peerTip, ok := cs.peerTips[connId]
	return peerTip, ok
}

// EagernessLimit is the Limit on Eagerness: the highest block number chain
// selection may reach while the cap is active.
type EagernessLimit struct {
	// Active reports whether the cap applies. It is false outside Genesis
	// selection mode (the node is caught up), and for a selector without a
	// security parameter.
	Active bool
	// Intersected is true when the limit was derived from a point common to
	// every candidate fragment, and false when the candidates share no
	// retained point and the limit fell back to the last point they shared,
	// or to the local tip if they never shared one.
	Intersected bool
	// Point is the common point of the candidate fragments, or the last one
	// they shared when not Intersected. It is the zero Point when the limit
	// is measured from the local tip.
	Point ocommon.Point
	// BlockNumber is the highest block number selection may reach: k past the
	// intersection or the last shared point, or k past the local tip when the
	// candidates never shared a point. It is never below k past the immutable
	// tip (the local tip less k).
	BlockNumber uint64
}

// EagernessLimit returns the current Limit on Eagerness.
func (cs *ChainSelector) EagernessLimit() EagernessLimit {
	releaseGeneration, generationCurrent := cs.pinCurrentHeaderCryptoGeneration()
	if !generationCurrent {
		return EagernessLimit{Active: true}
	}
	defer releaseGeneration()
	cs.mutex.RLock()
	defer cs.mutex.RUnlock()
	return cs.computeEagernessLimitLocked(nil, cs.localTip)
}

// TryEagernessLimit returns the current Limit on Eagerness without waiting for
// the ledger to finish a state transition. It returns false while one is in
// progress; during sync that is most of the time, because a block batch holds
// the transition for its whole database transaction.
func (cs *ChainSelector) TryEagernessLimit() (EagernessLimit, bool) {
	releaseGeneration, generationCurrent := cs.tryPinCurrentHeaderCryptoGeneration()
	if !generationCurrent {
		return EagernessLimit{}, false
	}
	defer releaseGeneration()
	cs.mutex.RLock()
	defer cs.mutex.RUnlock()
	return cs.computeEagernessLimitLocked(nil, cs.localTip), true
}

// computeEagernessLimitLocked derives the limit from the candidate fragments of
// every live, eligible, non-stale peer that has delivered a header, excluding
// peers whose advertised tip is wall-clock stale (advertisedTipStaleLocked).
//
// The cap is gated on the selection mode: Genesis mode is the syncing state,
// and Praos mode means the node has caught up, where the cap is off. Dingo has
// no separate Genesis State Machine, so the mode is the only sync signal.
// Before any candidate has delivered a header the cap is at its most
// conservative, k past the local tip.
//
// With a single candidate the intersection is that candidate's own head, so
// the cap never holds back a lone peer. Retained fragments are bounded, so
// candidates on one chain can stop sharing a retained point. A fragment that
// ends on the local chain at or below a local-chain point another holds still
// intersects it at its head (see localChainJoins); otherwise the limit stays k
// past the last common point recorded. Whichever point the limit is measured from,
// it is never below k past the immutable tip (localTip less k), as the
// reference's limit fragment never falls below the immutable tip. A fragment whose head is below the immutable tip cannot be
// switched to without a rollback past k, and the reference disconnects such a
// peer, so it is left out of the candidate set. Before the candidates have
// ever overlapped the limit is k past the local tip. The recorded point is the
// one piece of state this method writes, under its own mutex, so it is safe
// under the read lock.
//
// localTip is the applied tip the no-overlap-yet limit is measured from.
// include names a peer that counts as a candidate even when it is stale or
// ineligible, so a header's own sender is never held back by a candidate set
// that has dropped it. Pass nil for the selection view.
func (cs *ChainSelector) computeEagernessLimitLocked(
	include *ouroboros.ConnectionId,
	localTip ochainsync.Tip,
) EagernessLimit {
	return cs.computeEagernessLimitFromPeersLocked(
		include,
		localTip,
		cs.peerTipsIncludingCandidatesLocked(),
	)
}

func (cs *ChainSelector) computeEagernessLimitFromPeersLocked(
	include *ouroboros.ConnectionId,
	localTip ochainsync.Tip,
	peerTips iter.Seq2[ouroboros.ConnectionId, *PeerChainTip],
) EagernessLimit {
	if cs.mode != SelectionModeGenesis || cs.securityParam == 0 {
		cs.setEagernessAnchor(nil)
		return EagernessLimit{}
	}
	limit := EagernessLimit{
		Active: true,
		BlockNumber: safeAddUint64(
			localTip.BlockNumber,
			cs.securityParam,
		),
	}
	// The immutable tip is k blocks behind the applied tip. A fragment whose
	// head is below it cannot be switched to, since that would roll back more
	// than k blocks, so it does not bound the selection.
	immutableBlock := localTip.BlockNumber -
		min(localTip.BlockNumber, cs.securityParam)
	var fragmentStorage [2]CandidateFragment
	fragments := fragmentStorage[:0]
	// forced is set when include admits a peer the selection view excludes.
	// Such a view is the requester's alone, so it does not record the anchor:
	// the anchor is the last point the live candidates shared, and a forced
	// lone fragment's head was never shared with any of them.
	forced := false
	forcedFragment := -1
	for connId, peerTip := range peerTips {
		if peerTip.awaitingFirstHeader {
			continue
		}
		peerForced := false
		// A peer advertising a wall-clock-stale tip is never selectable, so
		// there is no switch to it for the limit to protect; counting it would
		// pin the limit at k past its fork point while it stays connected. The
		// ConnectionEligible hook drops a chainsync observer the same way: its
		// headers are not ingested, so its fragment can freeze. A connection
		// without a corroboration identity can never witness or be selected
		// while Genesis corroboration is active, so its fragment would only
		// hold back the identified candidates.
		if !cs.peerLiveEligibleNonStaleLocked(connId, peerTip) ||
			cs.advertisedTipStaleLocked(peerTip) ||
			!cs.loeCandidateConnectionLocked(connId) ||
			!cs.loeIdentifiedLocked(connId) {
			if include == nil || *include != connId {
				continue
			}
			peerForced = true
			forced = true
		}
		// A read-only view: callers hold the selector lock, so the retained
		// frontier does not need to be copied for this calculation.
		fragment := cs.eagernessFragmentLocked(connId, peerTip)
		if fragment.Len() == 0 {
			continue
		}
		// #nosec G115 -- the retained fragment length is bounded.
		head := fragment.baseBlock + uint64(fragment.Len()-1)
		if head < immutableBlock && !peerForced {
			continue
		}
		fragments = append(fragments, fragment)
		if peerForced {
			forcedFragment = len(fragments) - 1
		}
	}
	fragments = dropInertImmutableFragments(
		fragments,
		immutableBlock,
		forcedFragment,
	)
	if len(fragments) == 0 {
		if include == nil {
			cs.setEagernessAnchor(nil)
		}
		return limit
	}
	// Without a common retained point the limit holds at the last one the
	// candidates shared, but never below the immutable tip: the shared point
	// is stale once the local chain has moved more than k past it.
	fallback := func() EagernessLimit {
		anchor := cs.eagernessAnchorValue()
		if anchor == nil {
			return limit
		}
		if anchor.blockNumber < immutableBlock {
			limit.BlockNumber = safeAddUint64(
				immutableBlock,
				cs.securityParam,
			)
			return limit
		}
		limit.Point = clonePoint(anchor.point)
		limit.BlockNumber = safeAddUint64(
			anchor.blockNumber,
			cs.securityParam,
		)
		return limit
	}
	// Every point shared by all fragments lies on the first fragment, and the
	// lowest of its intersections with the others is the candidate. The
	// fragments are bounded windows, so two of the others can each hold their
	// fork point with the first and still share nothing with each other; only
	// a candidate every fragment retains is accepted. Without that check the
	// result would depend on which fragment map iteration put first.
	first := fragments[0]
	last := len(first.points) - 1
	// #nosec G115 -- last is bounded by the retained fragment length.
	common := ochainsync.Tip{
		Point:       clonePoint(first.points[last]),
		BlockNumber: first.baseBlock + uint64(last),
	}
	for _, other := range fragments[1:] {
		tip, ok := fragments[0].intersectTip(other)
		if !ok {
			tip, ok = cs.localChainIntersect(fragments[0], other, localTip)
		}
		if !ok {
			return fallback()
		}
		if tip.BlockNumber < common.BlockNumber {
			common = tip
		}
	}
	for _, fragment := range fragments[1:] {
		if !cs.fragmentHolds(fragment, common, localTip) {
			return fallback()
		}
	}
	if !forced {
		cs.retainEagernessAnchor(common.Point, common.BlockNumber)
	}
	limit.Intersected = true
	limit.Point = clonePoint(common.Point)
	limit.BlockNumber = safeAddUint64(
		max(common.BlockNumber, immutableBlock),
		cs.securityParam,
	)
	return limit
}

// dropInertImmutableFragments removes fragments that end exactly at the
// immutable tip and cannot constrain a selection: ones that share no point
// with any candidate extending past the immutable tip, and ones that are a
// strict prefix of such a candidate. A head at the immutable tip is either a
// prefix of the local chain or a fork deeper than k, and a peer that stopped
// delivering there keeps it indefinitely. Left in, it holds the limit at k
// past its last shared point, which is the applied tip once the local chain
// has advanced that far, and no later event can raise it. Fragments stalled
// at the same head agree only with each other, so they are judged against the
// extending candidates alone. A fork that shares a point with an extending
// candidate without being its prefix is kept: the candidates disagree, and the
// limit holds until one is removed. Without an extending candidate nothing is
// dropped. The fragment at keep, when non-negative, belongs to the forced
// sender and stays.
func dropInertImmutableFragments(
	fragments []CandidateFragment,
	immutableBlock uint64,
	keep int,
) []CandidateFragment {
	if immutableBlock == 0 {
		return fragments
	}
	var extending []CandidateFragment
	for _, fragment := range fragments {
		if fragmentHeadBlock(fragment) > immutableBlock {
			extending = append(extending, fragment)
		}
	}
	if len(extending) == 0 || len(extending) == len(fragments) {
		return fragments
	}
	// The caller owns this slice; forward compaction never overwrites an
	// unread fragment.
	kept := fragments[:0]
	for i, fragment := range fragments {
		if i == keep || fragmentHeadBlock(fragment) != immutableBlock ||
			!inertAgainst(fragment, extending) {
			kept = append(kept, fragment)
		}
	}
	clear(fragments[len(kept):])
	return kept
}

// inertAgainst reports whether fragment, which ends at the immutable tip, is a
// strict prefix of any extending candidate or shares no point with any of
// them. Every extending fragment ends past it, so containing its head makes it
// a strict prefix. The prefix check runs first so the verdict does not depend
// on candidate order.
func inertAgainst(
	fragment CandidateFragment,
	extending []CandidateFragment,
) bool {
	headPoint := fragment.HeadPoint()
	for _, other := range extending {
		if other.containsPoint(headPoint) {
			return true
		}
	}
	for _, other := range extending {
		if _, ok := fragment.intersectTip(other); ok {
			return false
		}
	}
	return true
}

// loeIdentifiedLocked reports whether connId may bound the Limit on
// Eagerness: always outside Genesis corroboration, and otherwise only with a
// corroboration identity. Must be called with cs.mutex held.
func (cs *ChainSelector) loeIdentifiedLocked(
	connId ouroboros.ConnectionId,
) bool {
	if !cs.genesisCorroborationActiveLocked() {
		return true
	}
	_, ok := cs.corroboratorIdentity(connId)
	return ok
}

// fragmentHeadBlock returns the block number of a non-empty fragment's head.
func fragmentHeadBlock(fragment CandidateFragment) uint64 {
	// #nosec G115 -- the retained fragment length is bounded.
	return fragment.baseBlock + uint64(fragment.Len()-1)
}

func (cs *ChainSelector) setEagernessAnchor(anchor *eagernessAnchor) {
	cs.eagernessAnchorMu.Lock()
	cs.eagernessAnchor = anchor
	cs.eagernessAnchorMu.Unlock()
}

func (cs *ChainSelector) retainEagernessAnchor(point ocommon.Point, blockNumber uint64) {
	cs.eagernessAnchorMu.Lock()
	defer cs.eagernessAnchorMu.Unlock()
	if anchor := cs.eagernessAnchor; anchor != nil &&
		anchor.blockNumber == blockNumber && pointsEqual(anchor.point, point) {
		return
	}
	cs.eagernessAnchor = &eagernessAnchor{
		point:       clonePoint(point),
		blockNumber: blockNumber,
	}
}

func (cs *ChainSelector) eagernessAnchorValue() *eagernessAnchor {
	cs.eagernessAnchorMu.Lock()
	defer cs.eagernessAnchorMu.Unlock()
	return cs.eagernessAnchor
}

// containsPoint reports whether the fragment retains point. Entries are in
// strictly ascending slot order, so a binary search finds the only candidate.
// The limit is recomputed on every delivered header under the selector lock,
// so this lookup must stay logarithmic in the retained frontier size.
func (f CandidateFragment) containsPoint(point ocommon.Point) bool {
	i, found := slices.BinarySearchFunc(
		f.points,
		point.Slot,
		func(entry ocommon.Point, slot uint64) int {
			return cmp.Compare(entry.Slot, slot)
		},
	)
	return found && bytes.Equal(f.points[i].Hash, point.Hash)
}

// SelectedTip returns the tip of the currently selected peer's chain truncated
// at the Limit on Eagerness: the highest point of that peer's retained
// fragment not past the limit, or the local tip when the fragment holds none.
// It returns false when no peer is selected.
func (cs *ChainSelector) SelectedTip() (ochainsync.Tip, bool) {
	releaseGeneration, generationCurrent := cs.pinCurrentHeaderCryptoGeneration()
	if !generationCurrent {
		return ochainsync.Tip{}, false
	}
	defer releaseGeneration()
	cs.mutex.RLock()
	defer cs.mutex.RUnlock()
	if cs.bestPeerConn == nil {
		return ochainsync.Tip{}, false
	}
	peerTip, ok := cs.peerTips[*cs.bestPeerConn]
	if !ok {
		return ochainsync.Tip{}, false
	}
	tip := peerTip.SelectionTip()
	limit := cs.computeEagernessLimitLocked(nil, cs.localTip)
	if !limit.Active || tip.BlockNumber <= limit.BlockNumber {
		return cloneObservedTip(tip), true
	}
	fragment := CandidateFragment{
		points:    peerTip.observedPoints,
		baseBlock: peerTip.observedPointBaseBlock,
	}
	if fragment.Len() > 0 && limit.BlockNumber >= fragment.baseBlock {
		offset := min(
			limit.BlockNumber-fragment.baseBlock,
			uint64(fragment.Len()-1), // #nosec G115 -- fragment length is bounded.
		)
		return ochainsync.Tip{
			Point:       clonePoint(fragment.points[offset]),
			BlockNumber: fragment.baseBlock + offset,
		}, true
	}
	return cloneObservedTip(cs.localTip), true
}

// beginEagernessLocked caches the limit for the duration of one evaluation so
// that each pairwise comparison does not recompute it. It returns whether the
// caller owns the cache and must call endEagernessLocked.
func (cs *ChainSelector) beginEagernessLocked() bool {
	if cs.eagerness != nil {
		return false
	}
	limit := cs.computeEagernessLimitLocked(nil, cs.localTip)
	cs.eagerness = &limit
	return true
}

func (cs *ChainSelector) endEagernessLocked(owned bool) {
	if owned {
		cs.eagerness = nil
	}
}

// indistinguishableUnderEagernessLocked reports whether two peers with
// different block numbers both reach the Limit on Eagerness, so that selection
// truncated at the limit cannot tell their chains apart.
func (cs *ChainSelector) indistinguishableUnderEagernessLocked(
	a, b ochainsync.Tip,
) bool {
	if cs.eagerness == nil || !cs.eagerness.Active ||
		a.BlockNumber == b.BlockNumber {
		return false
	}
	limit := cs.eagerness.BlockNumber
	return min(a.BlockNumber, limit) == min(b.BlockNumber, limit)
}

// eagernessPollInterval is how often AwaitEagernessLimit re-evaluates the
// limit. The limit also moves with the applied ledger tip, which has no change
// notification, so waiting on selector events alone would miss it.
const eagernessPollInterval = 100 * time.Millisecond

// AwaitEagernessLimit blocks until a header numbered blockNumber, delivered by
// connId, is within the Limit on Eagerness, and returns the context's error if
// it is cancelled first. It returns ErrEagernessPeerUntracked when connId is not
// tracked at entry or disappears while waiting. It returns immediately when
// the cap is inactive or the header is within the limit.
//
// appliedTip, when non-nil, supplies the applied ledger tip that the limit is
// measured from before the candidates have shared a point, and is re-read on
// every check. A running node gives the selector its local tip only at
// startup and then on the stall recycler's tick, which would hold a paused
// peer for the length of that interval; nil uses the selector's own local
// tip. The sender counts as a candidate even when stale, so a lone peer is
// never held back by the limit that its own fragment defines.
//
// The caller's chainsync callback blocks here, which stops that peer's header
// stream without discarding a header: the peer's cursor stays put and the
// header is delivered once the limit allows it.
func (cs *ChainSelector) AwaitEagernessLimit(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	blockNumber uint64,
	appliedTip func() ochainsync.Tip,
) error {
	within, tracked := cs.eagernessAdmissionStatus(
		ctx, connId, blockNumber, appliedTip,
	)
	if !tracked {
		return ErrEagernessPeerUntracked
	}
	if within {
		return nil
	}
	defer cs.pauseEagerness(connId)()
	ticker := time.NewTicker(eagernessPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			within, tracked := cs.eagernessAdmissionStatus(
				ctx, connId, blockNumber, appliedTip,
			)
			if !tracked {
				return ErrEagernessPeerUntracked
			}
			if within {
				return nil
			}
		}
	}
}

// pauseEagerness records that connId's header stream is held at the limit and
// returns the function that ends the pause. While a peer is paused it sends no
// tip updates, so without the record the pause itself would age the peer into
// staleness, drop it from every other candidate's view and release the cap.
func (cs *ChainSelector) pauseEagerness(
	connId ouroboros.ConnectionId,
) func() {
	return cs.pauseStream(connId, func(p *PeerChainTip) *int {
		return &p.eagernessPaused
	})
}

// pauseCatchUpBand records that connId's header stream is parked by the
// catch-up band and returns the function that ends the pause. It exempts the
// peer from staleness as pauseEagerness does, but does not make it a held
// peer for the eagerness standoff.
func (cs *ChainSelector) pauseCatchUpBand(
	connId ouroboros.ConnectionId,
) func() {
	return cs.pauseStream(connId, func(p *PeerChainTip) *int {
		return &p.catchUpPaused
	})
}

func (cs *ChainSelector) pauseStream(
	connId ouroboros.ConnectionId,
	counter func(*PeerChainTip) *int,
) func() {
	cs.mutex.Lock()
	peerTip, ok := cs.admissionPeerTipLocked(connId)
	if ok && peerTip != nil {
		*counter(peerTip)++
		if committed := cs.peerTips[connId]; committed != nil && committed != peerTip {
			*counter(committed)++
		}
	}
	cs.mutex.Unlock()
	if !ok || peerTip == nil {
		return func() {}
	}
	return func() {
		cs.mutex.Lock()
		if current, exists := cs.admissionPeerTipLocked(connId); exists && *counter(current) > 0 {
			*counter(current)--
			if committed := cs.peerTips[connId]; committed != nil && committed != current && *counter(committed) > 0 {
				*counter(committed)--
			}
		}
		cs.mutex.Unlock()
	}
}

// EagernessPaused reports whether connId's header stream is currently held by
// the selector, at the Limit on Eagerness or in the catch-up band. A held
// stream delivers no headers, so its silence is not a stall.
func (cs *ChainSelector) EagernessPaused(connId ouroboros.ConnectionId) bool {
	cs.mutex.RLock()
	defer cs.mutex.RUnlock()
	peerTip, ok := cs.admissionPeerTipLocked(connId)
	return ok && peerTip.streamPaused()
}

func (cs *ChainSelector) eagernessAdmissionStatus(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	blockNumber uint64,
	appliedTip func() ochainsync.Tip,
) (within, tracked bool) {
	// Read outside the lock: the ledger tip is the ledger's to guard.
	var applied ochainsync.Tip
	if appliedTip != nil {
		applied = appliedTip()
	}
	within, tracked, applied, current := cs.eagernessAdmissionStatusOnce(
		connId, blockNumber, appliedTip != nil, applied,
	)
	if !current {
		return false, true
	}
	// A held header may be held only because windows on one chain share no
	// retained point; once the points the computation asked about have been
	// looked up on the local chain, the limit is measured again. The lookups
	// read the ledger, so they run with no generation pinned.
	if tracked && !within && cs.resolveLocalJoins(ctx, applied) {
		// The answers hold for the tip they were looked up at; if the
		// applied tip moved meanwhile, the next poll measures afresh.
		if appliedTip != nil {
			if now := appliedTip(); now.BlockNumber != applied.BlockNumber ||
				!pointsEqual(now.Point, applied.Point) {
				return within, tracked
			}
		}
		within, tracked, _, current = cs.eagernessAdmissionStatusOnce(
			connId, blockNumber, true, applied,
		)
		if !current {
			return false, true
		}
	}
	return within, tracked
}

// eagernessAdmissionStatusOnce measures the limit once under the read lock,
// with the current header-crypto generation pinned; current is false when no
// generation could be pinned. Without a supplied applied tip it measures from
// the selector's own local tip, which it returns so a second measurement uses
// the same one.
func (cs *ChainSelector) eagernessAdmissionStatusOnce(
	connId ouroboros.ConnectionId,
	blockNumber uint64,
	haveApplied bool,
	applied ochainsync.Tip,
) (within, tracked bool, measuredFrom ochainsync.Tip, current bool) {
	releaseGeneration, generationCurrent := cs.pinCurrentHeaderCryptoGeneration()
	if !generationCurrent {
		return false, true, applied, false
	}
	defer releaseGeneration()
	cs.mutex.RLock()
	defer cs.mutex.RUnlock()
	if !haveApplied {
		applied = cs.localTip
	}
	limit := cs.computeEagernessLimitLocked(&connId, applied)
	if !limit.Active {
		return true, true, applied, true
	}
	if _, tracked := cs.admissionPeerTipLocked(connId); !tracked {
		return false, false, applied, true
	}
	return blockNumber <= limit.BlockNumber, true, applied, true
}
