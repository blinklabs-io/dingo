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
	"slices"
	"sort"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// PeerChainTip tracks the chain tip reported by a specific peer.
type PeerChainTip struct {
	ConnectionId ouroboros.ConnectionId
	// Tip is the remote peer's advertised chain tip. It is untrusted and may
	// be far ahead of the headers the peer has actually delivered.
	Tip ochainsync.Tip
	// ObservedTip is the latest header locally delivered by this peer. Chain
	// comparison and handoff decisions use this frontier.
	ObservedTip ochainsync.Tip
	// observedTipSet distinguishes a delivered origin/rollback frontier from
	// legacy callers that did not provide ObservedTip and need Tip as fallback.
	observedTipSet bool
	// awaitingFirstHeader marks an entry created from a chainsync rollback for
	// a connection the selector was not tracking (the post-FindIntersect
	// MsgRollBackward on a fresh or recycled connection). Such a peer has
	// confirmed an intersection but has not delivered a header yet, so its
	// ObservedTip carries the confirmed intersection point with block number 0.
	// That zero means "nothing delivered yet", NOT "this peer is at block 0",
	// and the two behind-filters in isPeerSelectableLocked would otherwise read
	// it as a peer implausibly far behind and skip it until its next
	// MsgRollForward. Cleared by the first delivered header.
	awaitingFirstHeader bool
	// rollbackBlockUnknown marks a tracked peer whose latest rollback landed
	// on a point outside its delivered-header history that the local chain
	// could not supply a block number for, so ObservedTip carries the point
	// with block number 0 meaning "unknown". Unlike awaitingFirstHeader the
	// peer has delivered headers on this connection. Cleared by the next
	// delivered header, a later rollback to a known block, or
	// restoreRollbackBlockNumber.
	rollbackBlockUnknown bool
	// eagernessPaused counts AwaitEagernessLimit calls holding this peer's
	// header stream at the Limit on Eagerness. Guarded by the selector mutex.
	eagernessPaused int
	// catchUpPaused counts AwaitCatchUpBand calls parking this peer's header
	// stream until the ledger catches up. It is kept apart from
	// eagernessPaused because that parked header has not been verified and
	// the peer is not at the limit, so it must not enter the eagerness
	// standoff. Guarded by the selector mutex.
	catchUpPaused int
	// jumpRecord marks a ChainSync Jumping record. A jumper sends no headers
	// by design, so its age says nothing about whether it is still there.
	jumpRecord  bool
	VRFOutput   []byte // VRF output from tip block for tie-breaking
	PraosView   PraosTiebreakerView
	LastUpdated time.Time
	// observedSlots is the recent slot-window frontier used for Genesis
	// density. observedPoints is the entry-bounded hash frontier used for
	// corroboration and GDD; it may retain older sparse points so a common
	// intersection is not lost merely because a peer advanced past the window.
	observedSlots  []uint64
	observedPoints []ocommon.Point
	// observedSlotsRef and observedPointsRef locate those views in shared,
	// append-only windows (see frontierWindow), so staging a frontier copy
	// shares history instead of duplicating it. Both views are replaced only
	// through the window helpers; the plain slices are read-only to every
	// other path.
	observedSlotsRef  windowRef[uint64]
	observedPointsRef windowRef[ocommon.Point]
	// observedPointBaseBlock is the block number of observedPoints[0]. The
	// remaining entries are consecutive block numbers, which lets density
	// comparisons align two frontiers without scanning a full Genesis window.
	observedPointBaseBlock uint64
	// sessionAnchor is the point the peer's chainsync last rolled back to when
	// the retained frontier did not hold it, including the rollback that
	// opens a session at its FindIntersect point. When the next header names
	// it as its parent, recordObservedLinkedPoint places it one block below
	// that header as the frontier's first point. Without it, two peers whose
	// forks branch at the point their sessions intersected share no frontier
	// point, and density comparison cannot find their common intersection.
	sessionAnchor      ocommon.Point
	sessionAnchorSet   bool
	observedTipHistory []ochainsync.Tip
	idling             bool
	// admittedTipHistory retains only points a ledger admission explicitly
	// accepted. It is separate from observedTipHistory because legacy rollback
	// and recovery observations are not proof of ledger admission.
	admittedTipHistory []ocommon.Point
}

// newPeerChainTipFromRollback creates the tracked tip for a peer that reported
// a chainsync rollback while the selector had no entry for its connection. The
// canonical case is the post-FindIntersect MsgRollBackward that a server sends
// on a fresh connection: it is the only chainsync traffic until the next block
// is minted, so a peer whose entry was dropped by a connection recycle would
// otherwise stay invisible to chain selection for a whole block interval.
//
// The entry deliberately records only what the exchange proved:
//   - Tip is the peer's advertised tip, untrusted exactly as on roll forward.
//   - ObservedTip is the intersection point the peer confirmed it holds, with
//     block number 0 because no header has been delivered. It is never the
//     advertised tip (mirroring ApplyRollback, which refuses that promotion).
//   - No observed slot/point frontier is recorded, so the peer contributes no
//     Genesis density and cannot corroborate another peer until it delivers
//     headers.
//
// awaitingFirstHeader marks the zero block number as "unknown" rather than
// "behind"; the first delivered header clears it and the peer is compared on
// its real frontier from then on.
func newPeerChainTipFromRollback(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	tip ochainsync.Tip,
) *PeerChainTip {
	peerTip := &PeerChainTip{
		ConnectionId:        connId,
		Tip:                 tip,
		ObservedTip:         ochainsync.Tip{Point: clonePoint(point)},
		observedTipSet:      true,
		awaitingFirstHeader: true,
		LastUpdated:         time.Now(),
	}
	peerTip.setSessionAnchor(point)
	return peerTip
}

// setSessionAnchor records point as the anchor for the next delivered header.
// The origin carries no hash and cannot anchor a frontier.
func (p *PeerChainTip) setSessionAnchor(point ocommon.Point) {
	if len(point.Hash) == 0 {
		return
	}
	p.sessionAnchor = clonePoint(point)
	p.sessionAnchorSet = true
}

// UpdateTip updates the peer's chain tip, VRF output, and last updated timestamp.
func (p *PeerChainTip) UpdateTip(tip ochainsync.Tip, vrfOutput []byte) {
	p.UpdateTipWithObserved(tip, tip, vrfOutput)
}

// UpdateTipWithObserved updates both the remote advertised tip and the latest
// locally observed frontier for the peer.
func (p *PeerChainTip) UpdateTipWithObserved(
	tip ochainsync.Tip,
	observedTip ochainsync.Tip,
	vrfOutput []byte,
) {
	p.UpdateTipWithObservedPraosView(
		tip,
		observedTip,
		vrfOutput,
		PraosTiebreakerViewFromTip(
			observedTip,
			vrfOutput,
			PraosTiebreakerConfigUnknown(),
		),
	)
}

// UpdateTipWithObservedPraosView updates the remote advertised tip, the latest
// locally observed frontier, the VRF output, and the Praos tiebreaker view for
// the peer. Callers must provide a PraosTiebreakerView derived from observedTip
// and the supplied vrfOutput when that VRF output participates in the view.
// The view is stored as supplied; this method does not validate consistency, so
// an inconsistent view can make later chain-selection comparisons incorrect.
func (p *PeerChainTip) UpdateTipWithObservedPraosView(
	tip ochainsync.Tip,
	observedTip ochainsync.Tip,
	vrfOutput []byte,
	praosView PraosTiebreakerView,
) {
	p.Tip = tip
	p.ObservedTip = observedTip
	p.observedTipSet = true
	p.awaitingFirstHeader = false
	p.rollbackBlockUnknown = false
	p.idling = false
	p.VRFOutput = vrfOutput
	p.PraosView = praosView
	p.LastUpdated = time.Now()
}

// ApplyRollback trims observed history at the rollback point and refreshes the
// peer tip to the chainsync tip reported with the rollback.
func (p *PeerChainTip) ApplyRollback(
	point ocommon.Point,
	tip ochainsync.Tip,
) {
	if p == nil {
		return
	}
	p.trimAdmittedTipHistory(point)
	previouslyUnknown := p.rollbackBlockUnknown
	p.rollbackBlockUnknown = false
	previousObservedTip := p.ObservedTip
	p.Tip = tip
	p.ObservedTip = ochainsync.Tip{Point: clonePoint(point)}
	p.observedTipSet = true
	p.idling = false
	if point.Slot == 0 && len(point.Hash) == 0 {
		p.observedTipHistory = nil
	} else {
		found := false
		if previousObservedTip.Point.Slot == point.Slot &&
			bytes.Equal(previousObservedTip.Point.Hash, point.Hash) {
			p.ObservedTip = cloneObservedTip(previousObservedTip)
			// A repeat of an unresolved rollback matches the zero block
			// number the previous one left behind, which is still unknown.
			p.rollbackBlockUnknown = previouslyUnknown &&
				previousObservedTip.BlockNumber == 0
			found = true
		}
		for i := len(p.observedTipHistory) - 1; !found && i >= 0; i-- {
			historyTip := p.observedTipHistory[i]
			if historyTip.Point.Slot == point.Slot &&
				bytes.Equal(historyTip.Point.Hash, point.Hash) {
				p.ObservedTip = cloneObservedTip(historyTip)
				p.observedTipHistory = p.observedTipHistory[:i+1]
				found = true
				break
			}
		}
		if !found {
			// RollBackward carries only a point, not its block number. If the
			// point is outside the bounded delivered-header history, retain the
			// point with a conservative zero block number instead of promoting
			// the peer's untrusted advertised tip.
			p.observedTipHistory = nil
			p.rollbackBlockUnknown = true
		}
	}
	p.VRFOutput = nil
	p.PraosView = PraosTiebreakerView{}
	p.LastUpdated = time.Now()
	if point.Slot == 0 && len(point.Hash) == 0 {
		p.resetObservedFrontier()
		return
	}
	keepSlots := sort.Search(len(p.observedSlots), func(i int) bool {
		return p.observedSlots[i] > point.Slot
	})
	p.observedSlots = windowTruncate(p.observedSlots, keepSlots)
	pointIdx := sort.Search(len(p.observedPoints), func(i int) bool {
		return p.observedPoints[i].Slot >= point.Slot
	})
	keepPoints := 0
	pointMatched := pointIdx < len(p.observedPoints) &&
		p.observedPoints[pointIdx].Slot == point.Slot &&
		bytes.Equal(p.observedPoints[pointIdx].Hash, point.Hash)
	if pointMatched {
		keepPoints = pointIdx + 1
	} else if len(p.observedPoints) > 0 {
		// A rollback outside the retained candidate fragment gives no proof
		// that the old slot frontier belongs to the new chain.
		p.observedSlots = nil
		keepSlots = 0
	}
	p.observedPoints = windowTruncate(p.observedPoints, keepPoints)
	if keepSlots == 0 {
		p.observedSlots = nil
		p.observedSlotsRef = windowRef[uint64]{}
	}
	if keepPoints == 0 {
		p.resetObservedPoints()
		p.setSessionAnchor(point)
	}
}

// restoreRollbackBlockNumber gives a rollback point that ApplyRollback left
// with an unknown block number the block number it has on the node's own
// chain. Without it the peer's own reference reads 0, and its next header,
// which continues from that point, is held to the catch-up ceiling instead of
// to its own frontier: past the ceiling an honest header is then refused
// rather than held until the ledger catches up. blockNumber 0 means unknown
// and changes nothing.
func (p *PeerChainTip) restoreRollbackBlockNumber(
	point ocommon.Point,
	blockNumber uint64,
) {
	if p == nil || blockNumber == 0 || p.ObservedTip.BlockNumber != 0 ||
		p.ObservedTip.Point.Slot != point.Slot ||
		!bytes.Equal(p.ObservedTip.Point.Hash, point.Hash) {
		return
	}
	p.ObservedTip.BlockNumber = blockNumber
	p.rollbackBlockUnknown = false
	p.observedTipHistory = []ochainsync.Tip{cloneObservedTip(p.ObservedTip)}
}

func (p *PeerChainTip) resetObservedPoints() {
	p.observedPoints = nil
	p.observedPointsRef = windowRef[ocommon.Point]{}
	p.observedPointBaseBlock = 0
	p.sessionAnchor = ocommon.Point{}
	p.sessionAnchorSet = false
}

func (p *PeerChainTip) resetObservedFrontier() {
	p.observedSlots = nil
	p.observedSlotsRef = windowRef[uint64]{}
	p.resetObservedPoints()
}

func (p *PeerChainTip) recordAdmittedTipPoint(
	point ocommon.Point,
	maxEntries int,
) {
	if p == nil {
		return
	}
	for len(p.admittedTipHistory) > 0 &&
		p.admittedTipHistory[len(p.admittedTipHistory)-1].Slot >= point.Slot {
		p.admittedTipHistory = p.admittedTipHistory[:len(p.admittedTipHistory)-1]
	}
	p.admittedTipHistory = append(
		p.admittedTipHistory,
		clonePoint(point),
	)
	if maxEntries <= 0 {
		maxEntries = 1
	}
	if len(p.admittedTipHistory) > maxEntries {
		p.admittedTipHistory = p.admittedTipHistory[len(p.admittedTipHistory)-maxEntries:]
	}
}

func (p *PeerChainTip) trimAdmittedTipHistory(point ocommon.Point) {
	if p == nil {
		return
	}
	if point.Slot == 0 && len(point.Hash) == 0 {
		p.admittedTipHistory = nil
		return
	}
	for i := range slices.Backward(p.admittedTipHistory) {
		admitted := p.admittedTipHistory[i]
		if admitted.Slot == point.Slot && bytes.Equal(admitted.Hash, point.Hash) {
			p.admittedTipHistory = p.admittedTipHistory[:i+1]
			return
		}
	}
	p.admittedTipHistory = nil
}

// recordObservedTipHistory retains enough delivered tips to restore the exact
// observed frontier on a protocol rollback. maxEntries is expressed in blocks;
// callers retain k+1 entries so any valid rollback within k can be resolved.
func (p *PeerChainTip) recordObservedTipHistory(
	tip ochainsync.Tip,
	maxEntries uint64,
) {
	p.recordObservedTipHistoryWithOwnership(tip, maxEntries, false)
}

func (p *PeerChainTip) recordOwnedObservedTipHistory(
	tip ochainsync.Tip,
	maxEntries uint64,
) {
	p.recordObservedTipHistoryWithOwnership(tip, maxEntries, true)
}

func (p *PeerChainTip) recordObservedTipHistoryWithOwnership(
	tip ochainsync.Tip,
	maxEntries uint64,
	owned bool,
) {
	if p == nil {
		return
	}
	if maxEntries == 0 {
		maxEntries = 1
	}
	p.observedTipSet = true
	if tip.Point.Slot == 0 && len(tip.Point.Hash) == 0 {
		p.observedTipHistory = nil
		return
	}
	for len(p.observedTipHistory) > 0 &&
		p.observedTipHistory[len(p.observedTipHistory)-1].Point.Slot >=
			tip.Point.Slot {
		p.observedTipHistory = p.observedTipHistory[:len(p.observedTipHistory)-1]
	}
	if !owned {
		tip = cloneObservedTip(tip)
	}
	p.observedTipHistory = append(p.observedTipHistory, tip)
	// #nosec G115 -- a slice length is non-negative and always fits uint64.
	for maxEntries > 0 &&
		uint64(len(p.observedTipHistory)) > maxEntries {
		p.observedTipHistory = p.observedTipHistory[1:]
	}
}

// isIdling reports whether this peer explicitly sent MsgAwaitReply after its
// last delivered header.
func (p *PeerChainTip) isIdling() bool { return p != nil && p.idling }

// streamPaused reports whether the selector is holding this peer's header
// stream for either reason. A paused peer sends no tips, so its silence is not
// evidence that it is gone.
func (p *PeerChainTip) streamPaused() bool {
	return p != nil && (p.eagernessPaused > 0 || p.catchUpPaused > 0)
}

// recordObservedLinkedPoint records a (slot, hash) point into the observed
// frontier used for Genesis density (observedSlots) and corroboration/GDD
// (observedPoints). Slots are bounded by the density window; hash-bearing
// points are independently bounded by entry count so sparse candidates retain
// their common intersection. The point frontier keeps consecutive block
// heights; a gap starts a new frontier so density comparison fails undecidable
// instead of assuming missing observations are adjacent.
//
// trackHashes gates the hash frontier: it is stored only in Genesis mode.
// When false the hash frontier is dropped, so normal
// Praos operation does not retain per-peer window-length hash history.
//
// link is the delivered header's parent link. The session anchor is placed one
// block below the header, so it is recorded only when the header names it as
// its parent and is not a boundary block, which repeats its parent's block
// number. A header whose parent was withheld from selection, or an unknown
// link, would otherwise misnumber it.
func (p *PeerChainTip) recordObservedLinkedPoint(
	point ocommon.Point,
	blockNumber uint64,
	window uint64,
	maxPoints uint64,
	trackHashes bool,
	link deliveredLink,
) {
	p.recordObservedLinkedPointWithOwnership(
		point, blockNumber, window, maxPoints, trackHashes, link, false,
	)
}

func (p *PeerChainTip) recordObservedLinkedPointWithOwnership(
	point ocommon.Point,
	blockNumber uint64,
	window uint64,
	maxPoints uint64,
	trackHashes bool,
	link deliveredLink,
	owned bool,
) {
	if p == nil {
		return
	}
	if !trackHashes {
		p.resetObservedPoints()
	} else if maxPoints == 0 {
		maxPoints = 1
	}
	slot := point.Slot
	// The origin carries no hash. A block at slot 0 does, and is a delivered
	// point like any other.
	if slot == 0 && len(point.Hash) == 0 {
		p.resetObservedFrontier()
		return
	}

	// Keep the history monotonic and bounded even if the observed frontier
	// rolls back. Genesis mode only needs the recent slot frontier, not the
	// full chain history.
	for len(p.observedSlots) > 0 &&
		p.observedSlots[len(p.observedSlots)-1] > slot {
		p.observedSlots = windowTruncate(
			p.observedSlots,
			len(p.observedSlots)-1,
		)
	}
	switch {
	case len(p.observedSlots) == 0 ||
		p.observedSlots[len(p.observedSlots)-1] < slot:
		p.observedSlots = windowAppend(
			&p.observedSlotsRef,
			p.observedSlots,
			slot,
			slotsEqual,
		)
	}
	if trackHashes {
		frontierPoint := point
		if !owned {
			frontierPoint = clonePoint(point)
		}
		var tailBlock uint64
		if len(p.observedPoints) > 0 {
			// #nosec G115 -- the retained slice is bounded by maxPoints.
			tailBlock = p.observedPointBaseBlock +
				uint64(len(p.observedPoints)-1)
		}
		switch {
		case len(p.observedPoints) == 0 && p.sessionAnchorSet &&
			blockNumber > 0 && p.sessionAnchor.Slot < slot &&
			!link.boundary && len(link.prevHash) > 0 &&
			bytes.Equal(link.prevHash, p.sessionAnchor.Hash):
			p.observedPointBaseBlock = blockNumber - 1
			p.observedPoints = windowAppend(
				&p.observedPointsRef,
				p.observedPoints,
				p.sessionAnchor,
				pointsEqual,
			)
			p.observedPoints = windowAppend(
				&p.observedPointsRef,
				p.observedPoints,
				frontierPoint,
				pointsEqual,
			)
		case len(p.observedPoints) == 0:
			p.observedPointBaseBlock = blockNumber
			p.observedPoints = windowAppend(
				&p.observedPointsRef,
				p.observedPoints,
				frontierPoint,
				pointsEqual,
			)
		case p.observedPoints[len(p.observedPoints)-1].Slot == slot &&
			blockNumber == tailBlock:
			p.observedPoints = windowAppend(
				&p.observedPointsRef,
				windowTruncate(p.observedPoints, len(p.observedPoints)-1),
				frontierPoint,
				pointsEqual,
			)
		case p.observedPoints[len(p.observedPoints)-1].Slot < slot &&
			blockNumber > p.observedPointBaseBlock &&
			blockNumber-p.observedPointBaseBlock ==
				uint64(len(p.observedPoints)):
			p.observedPoints = windowAppend(
				&p.observedPointsRef,
				p.observedPoints,
				frontierPoint,
				pointsEqual,
			)
		default:
			// A height gap or non-tail replacement cannot be represented by one
			// base height. Start a new contiguous frontier so intersection is
			// undecidable until enough linked headers have been observed again.
			p.resetObservedPoints()
			p.observedPointBaseBlock = blockNumber
			p.observedPoints = windowAppend(
				&p.observedPointsRef,
				nil,
				frontierPoint,
				pointsEqual,
			)
		}
		p.sessionAnchor = ocommon.Point{}
		p.sessionAnchorSet = false
		if uint64(len(p.observedPoints)) > maxPoints {
			excess := uint64(len(p.observedPoints)) - maxPoints
			// #nosec G115 -- excess is at most the retained slice length.
			p.observedPoints = windowTrimFront(
				&p.observedPointsRef,
				p.observedPoints,
				int(excess),
			)
			p.observedPointBaseBlock += excess
		}
	}

	if window == 0 {
		if len(p.observedSlots) > 1 {
			p.observedSlots = windowTrimFront(
				&p.observedSlotsRef,
				p.observedSlots,
				len(p.observedSlots)-1,
			)
		}
		return
	}

	var cutoff uint64
	if slot > window {
		cutoff = slot - window + 1
	} else {
		cutoff = 1
	}
	pruneIdx := 0
	for pruneIdx < len(p.observedSlots) &&
		p.observedSlots[pruneIdx] < cutoff {
		pruneIdx++
	}
	p.observedSlots = windowTrimFront(
		&p.observedSlotsRef,
		p.observedSlots,
		pruneIdx,
	)
}

// clonePoint returns a copy of point with its own hash backing array so the
// stored frontier does not alias the caller's chainsync buffers.
func clonePoint(point ocommon.Point) ocommon.Point {
	if len(point.Hash) == 0 {
		return ocommon.Point{Slot: point.Slot}
	}
	hash := make([]byte, len(point.Hash))
	copy(hash, point.Hash)
	return ocommon.Point{Slot: point.Slot, Hash: hash}
}

func cloneObservedTip(tip ochainsync.Tip) ochainsync.Tip {
	return ochainsync.Tip{
		Point:       clonePoint(tip.Point),
		BlockNumber: tip.BlockNumber,
	}
}

// cloneObservedPoints deep-copies an observed-point frontier, including each
// point's hash backing array, for use by the selector's deep-copy getters.
func cloneObservedPoints(points []ocommon.Point) []ocommon.Point {
	if len(points) == 0 {
		return nil
	}
	out := make([]ocommon.Point, len(points))
	for i, pt := range points {
		out[i] = clonePoint(pt)
	}
	return out
}

// observedHistoryConflictsAt reports whether this peer's recorded delivered
// header history contains a DIFFERENT block at point's slot.
//
// It is deliberately one-sided. A false result means "no contradiction found",
// which includes the common case where the slot is outside the retained
// history window (k+1 delivered tips) and therefore cannot be checked at all.
// Only a true result is evidence, and it is evidence of divergence: the two
// peers delivered conflicting blocks at the same slot, so they are not serving
// the same chain regardless of what they advertise.
func (p *PeerChainTip) observedHistoryConflictsAt(point ocommon.Point) bool {
	if p == nil || len(point.Hash) == 0 {
		return false
	}
	for _, historyTip := range p.observedTipHistory {
		if historyTip.Point.Slot != point.Slot {
			continue
		}
		return !bytes.Equal(historyTip.Point.Hash, point.Hash)
	}
	return false
}

// observedHistoriesConflict reports whether a and b's recorded delivered header
// histories hold different blocks at any slot both retain. Like
// observedHistoryConflictsAt it is one-sided: only a true result is evidence.
// Each history is strictly ascending by slot (recordObservedTipHistory drops
// every entry at or above a new slot), so one merge walk covers the overlap.
func observedHistoriesConflict(a, b *PeerChainTip) bool {
	if a == nil || b == nil {
		return false
	}
	i, j := 0, 0
	for i < len(a.observedTipHistory) && j < len(b.observedTipHistory) {
		pointA := a.observedTipHistory[i].Point
		pointB := b.observedTipHistory[j].Point
		switch {
		case pointA.Slot < pointB.Slot:
			i++
		case pointA.Slot > pointB.Slot:
			j++
		default:
			if len(pointA.Hash) > 0 && len(pointB.Hash) > 0 &&
				!bytes.Equal(pointA.Hash, pointB.Hash) {
				return true
			}
			i++
			j++
		}
	}
	return false
}

// observedBlocksAfter counts the delivered headers this peer's retained
// history holds in the slot range (fork.Slot, endSlot]. It requires fork
// itself in the history: the history keeps the latest k+1 delivered tips, so
// every header after a retained point is retained too and the count is exact.
// ok is false when fork is not retained.
func (p *PeerChainTip) observedBlocksAfter(
	fork ocommon.Point,
	endSlot uint64,
) (count uint64, ok bool) {
	if p == nil {
		return 0, false
	}
	for i, historyTip := range p.observedTipHistory {
		if !pointsEqual(historyTip.Point, fork) {
			continue
		}
		for _, later := range p.observedTipHistory[i+1:] {
			if later.Point.Slot > endSlot {
				break
			}
			count++
		}
		return count, true
	}
	return 0, false
}

func (p *PeerChainTip) observedDensity(window uint64) uint64 {
	if p == nil || len(p.observedSlots) == 0 {
		return 0
	}
	if window == 0 {
		return uint64(len(p.observedSlots))
	}

	latestSlot := p.observedSlots[len(p.observedSlots)-1]
	var cutoff uint64
	if latestSlot > window {
		cutoff = latestSlot - window + 1
	} else {
		cutoff = 1
	}
	// Slots are in strictly ascending order.
	i := sort.Search(len(p.observedSlots), func(i int) bool {
		return p.observedSlots[i] >= cutoff
	})
	// #nosec G115 -- i <= len(p.observedSlots), difference is non-negative
	return uint64(len(p.observedSlots) - i)
}

// SelectionTip returns the best locally observed frontier for this peer.
// When available, prefer the latest block the peer has actually delivered to
// us over its remote advertised tip. This avoids switching to peers whose
// far-end tip is high while their chainsync cursor is still lagging.
func (p *PeerChainTip) SelectionTip() ochainsync.Tip {
	if p == nil {
		return ochainsync.Tip{}
	}
	if p.observedTipSet || p.ObservedTip.BlockNumber > 0 ||
		p.ObservedTip.Point.Slot > 0 ||
		len(p.ObservedTip.Point.Hash) > 0 {
		return p.ObservedTip
	}
	return p.Tip
}

// AwaitingFirstHeader reports whether chain selection registered this peer
// from a chainsync rollback (newPeerChainTipFromRollback, the post-FindIntersect
// MsgRollBackward on a connection it was not tracking) and the peer has not
// delivered a header since. For such a peer SelectionTip is the point its
// session intersected at, carrying no block number, and it does not move until
// the peer's first RollForward arrives: it is evidence of the intersection and
// nothing else. Callers that reason about how far a peer has got need to tell
// that apart from a delivered frontier.
//
// It reads the awaitingFirstHeader flag rather than testing for a zero
// delivered block number, because the two are not the same property. A tracked
// peer that has delivered headers and then rolls back to a point outside its
// retained delivered-header history is also left with a zero block number
// (ApplyRollback keeps the point and cannot recover a block number for it),
// but it has delivered headers on this connection and is not awaiting its
// first one. So is a peer whose delivered frontier genuinely is origin.
func (p *PeerChainTip) AwaitingFirstHeader() bool {
	if p == nil {
		return false
	}
	return p.awaitingFirstHeader
}

// frontierUnknown reports whether SelectionTip carries a block number of 0 that
// means "not known" rather than "at block 0": the peer is awaiting its first
// header, or it rolled back to a point whose block number nothing could supply.
func (p *PeerChainTip) frontierUnknown() bool {
	return p != nil && (p.awaitingFirstHeader || p.rollbackBlockUnknown)
}

// Touch marks the peer as recently active without changing its advertised tip.
func (p *PeerChainTip) Touch() {
	p.LastUpdated = time.Now()
}

// IsStale returns true if the peer's tip hasn't been updated within the given
// duration.
func (p *PeerChainTip) IsStale(threshold time.Duration) bool {
	return time.Since(p.LastUpdated) > threshold
}
