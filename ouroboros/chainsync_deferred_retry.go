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

// Retries for withheld headers. A re-intersection drains the requests already
// sent, which a peer at its tip answers only with its next block, and an idle
// local ledger publishes no chain update. A withheld header therefore needs a
// retry that waits for neither.

package ouroboros

import (
	"bytes"
	"errors"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// maxWithheldHeaderRedeliveries bounds how often one withheld header is
// verified again without the peer resending it.
const maxWithheldHeaderRedeliveries = 4

// withheldHeader is a delivered roll-forward parked because it could not be
// verified yet.
type withheldHeader struct {
	ctx          ochainsync.CallbackContext
	blockType    uint
	header       gledger.BlockHeader
	arrival      time.Time
	redeliveries int
	// point and tip are the header's point and the tip the peer sent with it.
	point ocommon.Point
	tip   ochainsync.Tip
}

// headerRetryKey names one pending retry timer of a connection.
type headerRetryKey struct {
	conn     ouroboros.ConnectionId
	ancestry bool
}

// chainsyncCallbackLock returns the lock that keeps a redelivery of a withheld
// header apart from connId's protocol callbacks, which hold it shared.
func (o *Ouroboros) chainsyncCallbackLock(
	connId ouroboros.ConnectionId,
) *sync.RWMutex {
	stored, loaded := o.chainsyncCallbackLocks.LoadOrStore(
		connId,
		&sync.RWMutex{},
	)
	lock := stored.(*sync.RWMutex)
	// A callback can start after the close handler dropped the connection's
	// lock. The connection leaves connManager before that handler runs, so
	// the lock stored here is dropped again rather than kept forever.
	if !loaded && o.connManager != nil &&
		o.connManager.GetConnectionById(connId) == nil {
		o.chainsyncCallbackLocks.CompareAndDelete(connId, lock)
	}
	return lock
}

// armHeaderRetry runs fn when the connection's deferred-recovery window ends,
// or after one window if none is running. A retry already pending under key is
// kept.
func (o *Ouroboros) armHeaderRetry(key headerRetryKey, fn func()) {
	now := time.Now()
	cooldown := o.deferredRecoveryWindow()
	onset := now.Add(cooldown)
	if key.conn.RemoteAddr != nil {
		o.deferredRecoveryRecycleMu.Lock()
		at, ok := o.deferredRecoveryRecycleAt[key.conn.RemoteAddr.String()]
		o.deferredRecoveryRecycleMu.Unlock()
		if end := at.Add(cooldown); ok && end.After(now) {
			onset = end
		}
	}
	o.headerRetryMu.Lock()
	defer o.headerRetryMu.Unlock()
	if o.headerRetryStopped || o.headerRetries[key] != nil {
		return
	}
	if o.headerRetries == nil {
		o.headerRetries = make(map[headerRetryKey]*time.Timer)
	}
	var timer *time.Timer
	timer = time.AfterFunc(onset.Sub(now), func() {
		o.headerRetryMu.Lock()
		if o.headerRetries[key] != timer {
			o.headerRetryMu.Unlock()
			return
		}
		delete(o.headerRetries, key)
		o.headerRetryMu.Unlock()
		if !o.networkIngestHeld() {
			fn()
		}
	})
	o.headerRetries[key] = timer
}

// stopHeaderRetries cancels every pending retry and refuses new ones.
func (o *Ouroboros) stopHeaderRetries() {
	o.headerRetryMu.Lock()
	defer o.headerRetryMu.Unlock()
	o.headerRetryStopped = true
	for key, timer := range o.headerRetries {
		timer.Stop()
		delete(o.headerRetries, key)
	}
}

func (o *Ouroboros) cancelHeaderRetries(connId ouroboros.ConnectionId) {
	o.headerRetryMu.Lock()
	defer o.headerRetryMu.Unlock()
	for _, ancestry := range []bool{false, true} {
		key := headerRetryKey{conn: connId, ancestry: ancestry}
		if timer := o.headerRetries[key]; timer != nil {
			timer.Stop()
			delete(o.headerRetries, key)
		}
	}
}

func (o *Ouroboros) armDeferredHeaderRetry(connId ouroboros.ConnectionId) {
	o.armHeaderRetry(
		headerRetryKey{conn: connId},
		func() { o.retryDeferredHeader(connId) },
	)
}

// armWithheldHeaderRetry arms a retry when connId has a header to redeliver.
func (o *Ouroboros) armWithheldHeaderRetry(connId ouroboros.ConnectionId) {
	o.deferredHeaderRecoveryMu.Lock()
	withheld := o.withheldHeaders[connId]
	redeliver := withheld != nil &&
		withheld.redeliveries < maxWithheldHeaderRedeliveries
	o.deferredHeaderRecoveryMu.Unlock()
	if redeliver {
		o.armDeferredHeaderRetry(connId)
	}
}

// retryDeferredHeader verifies a parked header again and, when a
// re-intersection for it was refused by the cooldown and is still needed,
// schedules it.
func (o *Ouroboros) retryDeferredHeader(connId ouroboros.ConnectionId) {
	o.deferredHeaderRecoveryMu.Lock()
	owed := o.deferredHeaderRecovery[connId].refused
	o.deferredHeaderRecoveryMu.Unlock()
	o.redeliverWithheldHeader(connId)
	o.deferredHeaderRecoveryMu.Lock()
	state, ok := o.deferredHeaderRecovery[connId]
	if ok && owed {
		state.refused = true
		o.deferredHeaderRecovery[connId] = state
	}
	o.deferredHeaderRecoveryMu.Unlock()
	if !ok || !state.refused || o.futureHeaderResyncPending(connId) ||
		o.peerTipBelowLocalTip(state.tip) {
		return
	}
	now := time.Now()
	if !o.claimDeferredRecoveryRecycle(connId, now) {
		o.armDeferredHeaderRetry(connId)
		return
	}
	if !o.scheduleHeaderResync(
		connId,
		now,
		event.ChainsyncResyncReasonHeaderValidationRecovery,
	) {
		o.releaseDeferredRecoveryRecycle(connId, now)
		return
	}
	o.deferredHeaderRecoveryMu.Lock()
	if current, ok := o.deferredHeaderRecovery[connId]; ok {
		current.refused = false
		o.deferredHeaderRecovery[connId] = current
		if o.deferredHeaderIdleRetry == nil {
			o.deferredHeaderIdleRetry = make(map[ouroboros.ConnectionId][]byte)
		}
		o.deferredHeaderIdleRetry[connId] = current.baseline.Point.Hash
	}
	o.deferredHeaderRecoveryMu.Unlock()
}

// redeliverWithheldHeader passes a parked header through roll-forward
// admission again, with every gate of its first delivery. It does so only
// while the peer's protocol cursor still stands on that header. A header that
// defers again is parked again.
func (o *Ouroboros) redeliverWithheldHeader(connId ouroboros.ConnectionId) {
	if o.chainsyncState == nil {
		return
	}
	lock := o.chainsyncCallbackLock(connId)
	lock.Lock()
	unlock := sync.OnceFunc(lock.Unlock)
	defer unlock()
	o.deferredHeaderRecoveryMu.Lock()
	withheld := o.withheldHeaders[connId]
	o.deferredHeaderRecoveryMu.Unlock()
	if withheld == nil ||
		withheld.redeliveries >= maxWithheldHeaderRedeliveries {
		return
	}
	cursor, ok := o.chainsyncState.ClientProtocolPoint(connId)
	if !ok || !bytes.Equal(cursor.Hash, withheld.point.Hash) ||
		o.chainsyncCursorCondemned(withheld.ctx) {
		return
	}
	// Admission supersedes the parked recovery; a header that defers again
	// parks a new one.
	o.deferredHeaderRecoveryMu.Lock()
	delete(o.deferredHeaderRecovery, connId)
	delete(o.withheldHeaders, connId)
	o.deferredHeaderRecoveryMu.Unlock()
	withheld.redeliveries++
	err := o.chainsyncClientRollForwardLocked(
		withheld.ctx,
		withheld.blockType,
		withheld.header,
		withheld.tip,
		withheld.arrival,
		withheld,
	)
	if err == nil || errors.Is(err, ochainsync.ErrStopSyncProcess) {
		return
	}
	o.config.Logger.Warn(
		"chainsync: redelivery of withheld header failed",
		"component", "ouroboros",
		"slot", withheld.point.Slot,
		"connection_id", connId.String(),
		"error", err,
	)
	// The same error from the protocol callback would end the connection.
	// Closing waits for that callback loop, which may be waiting on the lock.
	unlock()
	o.closeConnectionForChainsyncResync(
		connId,
		event.ChainsyncResyncReasonHeaderValidationRecovery,
	)
}
