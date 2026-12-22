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
	"context"
	"sync"
	"time"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// maxLocalJoinQueries bounds the points queued for lookup at one local tip.
// Each candidate contributes at most its first and last retained point.
const maxLocalJoinQueries = 256

// localJoinRetryAfter is how long a point not found on the local chain stays
// unknown before it is looked up again. The lookup cannot tell a point off the
// chain from a failed read.
const localJoinRetryAfter = 2 * time.Second

// localChainJoins records, for one local tip, which fragment points were
// found on the node's own chain and at what block number.
//
// The reference node's candidate fragments all run back to its immutable tip
// along its own chain, so two peers on that chain always share a point. The
// selector keeps only a bounded window of each peer's headers, and a peer
// re-intersected at the local tip starts its window there, so a peer a few
// blocks behind on the same chain can share no retained point with it. A
// point found on the local chain restores the shared part: every ancestor of
// a point on the local chain is on the local chain, so a window holding such
// a point holds, in the reference's terms, every local-chain point below it.
//
// Lookups need the ledger and run without the selector lock, so the limit
// computation, which holds the lock, only reads recorded answers and asks
// for the ones it lacks; a waiter at the limit looks them up and recomputes.
// The answers hold only for the local tip they were looked up at.
type localChainJoins struct {
	mu      sync.Mutex
	tip     ocommon.Point
	blocks  map[string]localChainBlock
	wanted  []ocommon.Point
	wantKey map[string]struct{}
}

type localChainBlock struct {
	number uint64
	onLoc  bool
	at     time.Time
}

func localJoinKey(point ocommon.Point) string {
	return string(point.Hash)
}

// lookup returns point's block number on the local chain as recorded for
// localTip, and whether it was recorded there. The local tip itself is on the
// local chain without a lookup. A point with no answer is queued for one.
func (j *localChainJoins) lookup(
	point ocommon.Point,
	localTip ochainsync.Tip,
) (uint64, bool) {
	if len(point.Hash) == 0 {
		return 0, false
	}
	if point.Slot == localTip.Point.Slot &&
		bytes.Equal(point.Hash, localTip.Point.Hash) {
		return localTip.BlockNumber, true
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.blocks == nil || !pointsEqual(j.tip, localTip.Point) {
		j.resetLocked(localTip.Point)
	}
	key := localJoinKey(point)
	if answer, ok := j.blocks[key]; ok &&
		!answer.onLoc && time.Since(answer.at) >= localJoinRetryAfter {
		delete(j.blocks, key)
	}
	if answer, ok := j.blocks[key]; ok {
		// The lookup also answers for queued headers, which a new queue can
		// replace while the applied tip stays put. Only applied blocks are
		// fixed for as long as the tip is.
		return answer.number,
			answer.onLoc && answer.number <= localTip.BlockNumber
	}
	if _, queued := j.wantKey[key]; !queued &&
		len(j.wanted) < maxLocalJoinQueries {
		j.wantKey[key] = struct{}{}
		j.wanted = append(j.wanted, clonePoint(point))
	}
	return 0, false
}

func (j *localChainJoins) resetLocked(tip ocommon.Point) {
	j.tip = clonePoint(tip)
	j.blocks = make(map[string]localChainBlock)
	j.wanted = nil
	j.wantKey = make(map[string]struct{})
}

// takeWanted returns the queued points for localTip and clears the queue.
func (j *localChainJoins) takeWanted(tip ocommon.Point) []ocommon.Point {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.blocks == nil || !pointsEqual(j.tip, tip) {
		return nil
	}
	wanted := j.wanted
	j.wanted = nil
	clear(j.wantKey)
	return wanted
}

// record stores the answers looked up at tip: each point's block number and
// whether it was found on the local chain. Answers for a tip that has since
// been replaced are dropped.
func (j *localChainJoins) record(
	tip ocommon.Point,
	points []ocommon.Point,
	numbers []uint64,
	found []bool,
) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.blocks == nil || !pointsEqual(j.tip, tip) {
		return
	}
	now := time.Now()
	for i, point := range points {
		j.blocks[localJoinKey(point)] = localChainBlock{
			number: numbers[i],
			onLoc:  found[i],
			at:     now,
		}
	}
}

// localChainReach returns the highest block number at which fragment holds a
// point on the local chain, judged by its first and last retained points.
// Every local-chain point at or below that block is on the fragment's chain.
func (cs *ChainSelector) localChainReach(
	fragment CandidateFragment,
	localTip ochainsync.Tip,
) (uint64, bool) {
	if fragment.Len() == 0 {
		return 0, false
	}
	head := fragmentHeadBlock(fragment)
	// Both ends are looked up before either answer is used, so one pass
	// queues every point a later pass needs.
	headNumber, headOK := cs.localJoins.lookup(
		fragment.points[len(fragment.points)-1],
		localTip,
	)
	baseNumber, baseOK := cs.localJoins.lookup(fragment.points[0], localTip)
	if headOK && headNumber == head {
		return head, true
	}
	if baseOK && baseNumber == fragment.baseBlock {
		return baseNumber, true
	}
	return 0, false
}

// localChainIntersect returns the shared point of two fragments that retain
// none in common, when one of them ends on the local chain no higher than the
// local tip and at or below a local-chain point the other holds. That head is
// then on both chains and is the last point the shorter one has, so it is
// their intersection.
func (cs *ChainSelector) localChainIntersect(
	a, b CandidateFragment,
	localTip ochainsync.Tip,
) (ochainsync.Tip, bool) {
	for _, pair := range [2][2]CandidateFragment{{a, b}, {b, a}} {
		lower, other := pair[0], pair[1]
		if lower.Len() == 0 {
			continue
		}
		head := fragmentHeadBlock(lower)
		if head > localTip.BlockNumber {
			continue
		}
		headPoint := lower.points[len(lower.points)-1]
		number, ok := cs.localJoins.lookup(headPoint, localTip)
		reach, reachOK := cs.localChainReach(other, localTip)
		if !ok || number != head || !reachOK || reach < head {
			continue
		}
		return ochainsync.Tip{
			Point:       clonePoint(headPoint),
			BlockNumber: head,
		}, true
	}
	return ochainsync.Tip{}, false
}

// fragmentHolds reports whether fragment holds the point common, either
// retained or, for a point on the local chain, below a local-chain point the
// fragment holds.
func (cs *ChainSelector) fragmentHolds(
	fragment CandidateFragment,
	common ochainsync.Tip,
	localTip ochainsync.Tip,
) bool {
	if fragment.containsPoint(common.Point) {
		return true
	}
	number, ok := cs.localJoins.lookup(common.Point, localTip)
	if !ok || number != common.BlockNumber {
		return false
	}
	reach, ok := cs.localChainReach(fragment, localTip)
	return ok && reach >= common.BlockNumber
}

// resolveLocalJoins looks up the points the last limit computation at
// localTip asked about and reports whether it recorded any. It looks nothing
// up once ctx is cancelled. It must be called without cs.mutex held: the
// lookup reads the ledger.
func (cs *ChainSelector) resolveLocalJoins(
	ctx context.Context,
	localTip ochainsync.Tip,
) bool {
	if cs.config.LocalChainPointBlockNumber == nil &&
		cs.config.LocalPointBlockNumber == nil {
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	wanted := cs.localJoins.takeWanted(localTip.Point)
	if len(wanted) == 0 {
		return false
	}
	numbers := make([]uint64, len(wanted))
	found := make([]bool, len(wanted))
	// The resolver takes no context, so a cancelled wait stops between
	// lookups; points not looked up are queued again by the next measurement.
	done := 0
	for i, point := range wanted {
		if ctx.Err() != nil {
			break
		}
		numbers[i], found[i] = cs.localPointBlockNumberFound(point)
		done++
	}
	cs.localJoins.record(
		localTip.Point, wanted[:done], numbers[:done], found[:done],
	)
	return done > 0
}
