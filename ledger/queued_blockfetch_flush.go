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

package ledger

import (
	"time"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// queuedBlockfetchMaxWait bounds how long an admitted queue below the batch
// threshold may accumulate. queuedBlockfetchIdleWait ends accumulation earlier
// once no header has joined the queue for that long: a queue that has stopped
// growing gains nothing from the rest of the maximum, while a steady stream
// keeps re-proving it is still growing and accumulates up to the maximum. It
// sits above the chainsync pipeline's round trip so that ordinary inter-header
// gaps in a flowing stream do not cut a batch short.
const (
	queuedBlockfetchMaxWait  = time.Second
	queuedBlockfetchIdleWait = 250 * time.Millisecond
)

type queuedBlockfetchFlush struct {
	head ocommon.Point
	// deadline is the first arming's maximum; lastHeader is when a header
	// last joined the queue. Both are guarded by queuedBlockfetchFlushMu.
	deadline   time.Time
	lastHeader time.Time
	timer      *time.Timer
}

// armQueuedBlockfetchFlush bounds accumulation of an already admitted queue.
// Further headers keep the first deadline: resetting it on every arrival would
// let a slow stream postpone body fetching indefinitely. They only postpone
// the idle cutoff, which never moves past that deadline.
func (ls *LedgerState) armQueuedBlockfetchFlush() {
	if ls.closed.Load() || ls.ctx == nil || ls.ctx.Err() != nil {
		return
	}
	head, _, count := ls.chain.HeaderRangeAfter(0, 1)
	if count == 0 {
		return
	}
	now := time.Now()
	ls.queuedBlockfetchFlushMu.Lock()
	defer ls.queuedBlockfetchFlushMu.Unlock()
	if ls.closed.Load() {
		return
	}
	deadline := now.Add(queuedBlockfetchMaxWait)
	if current := ls.queuedBlockfetchFlush; current != nil {
		if pointMatches(current.head, head) {
			current.lastHeader = now
			return
		}
		current.timer.Stop()

		// If a stored prefix moved the head, then keep the deadline, so that
		// headers admitted under it are not postponed by every later prefix.
		deadline = current.deadline
	}

	flush := &queuedBlockfetchFlush{
		head:       head,
		deadline:   deadline,
		lastHeader: now,
	}
	ls.queuedBlockfetchFlush = flush
	ls.scheduleQueuedBlockfetchFlushLocked(
		flush,
		max(min(queuedBlockfetchIdleWait, deadline.Sub(now)), 0),
	)
}

func (ls *LedgerState) scheduleQueuedBlockfetchFlushLocked(
	flush *queuedBlockfetchFlush,
	delay time.Duration,
) {
	flush.timer = time.AfterFunc(delay, func() {
		ls.queuedBlockfetchFlushDue(flush)
	})
}

// queuedBlockfetchFlushDue flushes once the queue has been idle for
// queuedBlockfetchIdleWait or the first deadline has passed, and otherwise
// re-arms for whichever of the two comes first.
func (ls *LedgerState) queuedBlockfetchFlushDue(flush *queuedBlockfetchFlush) {
	now := time.Now()
	ls.queuedBlockfetchFlushMu.Lock()
	if ls.queuedBlockfetchFlush != flush || ls.closed.Load() {
		ls.queuedBlockfetchFlushMu.Unlock()
		return
	}
	due := flush.lastHeader.Add(queuedBlockfetchIdleWait)
	if flush.deadline.Before(due) {
		due = flush.deadline
	}
	if now.Before(due) {
		ls.scheduleQueuedBlockfetchFlushLocked(flush, due.Sub(now))
		ls.queuedBlockfetchFlushMu.Unlock()
		return
	}
	ls.queuedBlockfetchFlushMu.Unlock()
	ls.flushQueuedBlockfetchAfterWait(flush)
}

func (ls *LedgerState) stopQueuedBlockfetchFlush() {
	ls.queuedBlockfetchFlushMu.Lock()
	defer ls.queuedBlockfetchFlushMu.Unlock()
	if flush := ls.queuedBlockfetchFlush; flush != nil {
		flush.timer.Stop()
		ls.queuedBlockfetchFlush = nil
	}
}

func (ls *LedgerState) flushQueuedBlockfetchAfterWait(
	flush *queuedBlockfetchFlush,
) {
	// Match normal header admission's lock order. The callback itself does
	// no network work; Close already drains the continuation worker below.
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	ls.queuedBlockfetchFlushMu.Lock()
	current := ls.queuedBlockfetchFlush == flush
	if current {
		ls.queuedBlockfetchFlush = nil
	}
	ls.queuedBlockfetchFlushMu.Unlock()

	// If ingest is held, then fetch nothing, so that no block-fetch goes out
	// under a hold; its release discards the queue. The flag is read under
	// chainsyncMutex, which the hold takes for its discard after setting it.
	if !current || ls.NetworkIngestHeld() ||
		ls.closed.Load() || ls.ctx == nil || ls.ctx.Err() != nil ||
		ls.chainsyncBlockfetchReadyChan != nil ||
		ls.blockfetchContinuationPending {
		return
	}
	head, _, count := ls.chain.HeaderRangeAfter(0, 1)
	if count == 0 || !pointMatches(head, flush.head) {
		return
	}
	// With no selected peer (after selected-to-none), fetch from the pipeline
	// owner, as threshold dispatch and the stalled-queue path do: the queued
	// headers already passed the ingress gates, and this deadline is one-shot,
	// so returning here strands a quiet queue below the batch threshold.
	conn := ls.headerPipelineConnId
	if ls.config.GetActiveConnectionFunc != nil {
		if active := ls.config.GetActiveConnectionFunc(); active != nil {
			conn = *active
		}
	}
	if connIdKey(conn) == "" || !ls.isConnectionLive(conn) {
		return
	}
	ls.startQueuedBlockfetchFromEventLocked(
		conn, conn, "queued header batch flush failed",
	)
}
