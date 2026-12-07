// Copyright 2025 Blink Labs Software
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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	olocaltxmonitor "github.com/blinklabs-io/gouroboros/protocol/localtxmonitor"
)

// errLocalTxMonitorUnavailable is returned by the LocalTxMonitor callback when
// this Ouroboros was built without a ledger state or a mempool.
var errLocalTxMonitorUnavailable = errors.New(
	"local-tx-monitor: ledger state or mempool unavailable",
)

// errLocalTxMonitorNoChangeFeed is returned when an AwaitAcquire cannot
// observe mempool changes because the event bus is missing or has shut down.
var errLocalTxMonitorNoChangeFeed = errors.New(
	"local-tx-monitor: mempool change events unavailable",
)

func (o *Ouroboros) localtxmonitorServerConnOpts(
	trackActivity ...bool,
) []olocaltxmonitor.LocalTxMonitorOptionFunc {
	track := activityTrackingEnabled(trackActivity)
	return []olocaltxmonitor.LocalTxMonitorOptionFunc{
		olocaltxmonitor.WithGetMempoolFunc(
			o.instrumentLocaltxmonitorGetMempool(
				o.localtxmonitorServerGetMempool,
				track,
			),
		),
		olocaltxmonitor.WithAwaitMempoolFunc(
			o.instrumentLocaltxmonitorAwaitMempool(
				o.localtxmonitorServerAwaitMempool,
				track,
			),
		),
	}
}

// instrumentLocaltxmonitorAwaitMempool holds the trusted connection's
// activity for the whole AwaitAcquire wait: the client has no agency while
// it waits, so its silence is not idleness and must not trip the idle
// deadline however long the mempool stays unchanged. The activity is one-way
// because the reply is owed by the GetMempool callback the server runs after
// the wait; counting it here too would leave a response that never arrives
// and keep the deadline suspended after the reply.
func (o *Ouroboros) instrumentLocaltxmonitorAwaitMempool(
	fn olocaltxmonitor.AwaitMempoolFunc,
	trackActivity bool,
) olocaltxmonitor.AwaitMempoolFunc {
	return func(
		ctx context.Context,
		callbackCtx olocaltxmonitor.CallbackContext,
		slotNo uint64,
		txs []olocaltxmonitor.TxAndEraId,
	) error {
		endActivity := o.beginTrustedNtCOneWayActivity(
			trackActivity,
			callbackCtx.ConnectionId,
			olocaltxmonitor.ProtocolId,
		)
		defer endActivity()
		start := time.Now()
		err := fn(ctx, callbackCtx, slotNo, txs)
		o.recordProtocolMessage("localtxmonitor", err, time.Since(start))
		return err
	}
}

func (o *Ouroboros) instrumentLocaltxmonitorGetMempool(
	fn func(olocaltxmonitor.CallbackContext) (uint64, uint32, []olocaltxmonitor.TxAndEraId, error),
	trackActivity bool,
) func(olocaltxmonitor.CallbackContext) (uint64, uint32, []olocaltxmonitor.TxAndEraId, error) {
	return func(ctx olocaltxmonitor.CallbackContext) (uint64, uint32, []olocaltxmonitor.TxAndEraId, error) {
		endActivity := o.beginTrustedNtCActivity(
			trackActivity,
			ctx.ConnectionId,
			olocaltxmonitor.ProtocolId,
		)
		defer endActivity()
		start := time.Now()
		slot, capacity, txs, err := fn(ctx)
		o.recordProtocolMessage("localtxmonitor", err, time.Since(start))
		return slot, capacity, txs, err
	}
}

func (o *Ouroboros) localtxmonitorServerGetMempool(
	ctx olocaltxmonitor.CallbackContext,
) (uint64, uint32, []olocaltxmonitor.TxAndEraId, error) {
	if o.ledgerState == nil || o.mempool == nil {
		return 0, 0, nil, errLocalTxMonitorUnavailable
	}
	tip := o.ledgerTip()
	capacity := o.mempool.CapacityBytes()
	if capacity < 0 || capacity > math.MaxUint32 {
		return 0, 0, nil, fmt.Errorf(
			"mempool capacity %d cannot be represented by LocalTxMonitor",
			capacity,
		)
	}
	mempoolTxs := o.mempool.Transactions()
	retTxs := make([]olocaltxmonitor.TxAndEraId, len(mempoolTxs))
	for i := range mempoolTxs {
		retTxs[i] = olocaltxmonitor.TxAndEraId{
			EraId: mempoolTxs[i].Type,
			Tx:    mempoolTxs[i].Cbor,
		}
	}
	return tip.Point.Slot, uint32(
		capacity,
	), retTxs, nil // #nosec G115 -- range checked above
}

// localtxmonitorServerAwaitMempool serves an Acquire sent while a snapshot is
// held (AwaitAcquire): it returns once the snapshot GetMempool would take
// differs from the held one in its slot or its transactions, as the
// reference node does. There is no time limit; ctx ends the wait when the
// connection closes.
//
// The subscriptions are made before the first comparison, so a change that
// lands between the comparison and the wait still wakes the waiter. The
// handlers only mark a pending wake, never block, and coalesce bursts, so a
// slow comparison neither holds up publishers nor lets the bus detach the
// waiter. A wake that leaves the snapshot as held, such as a tip event for
// the same slot, keeps waiting.
func (o *Ouroboros) localtxmonitorServerAwaitMempool(
	ctx context.Context,
	_ olocaltxmonitor.CallbackContext,
	slotNo uint64,
	txs []olocaltxmonitor.TxAndEraId,
) error {
	if o.ledgerState == nil || o.mempool == nil {
		return errLocalTxMonitorUnavailable
	}
	if o.eventBus == nil {
		return errLocalTxMonitorNoChangeFeed
	}
	wake := make(chan struct{}, 1)
	signal := func(event.Event) {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	for _, eventType := range []event.EventType{
		mempool.AddTransactionEventType,
		mempool.RemoveTransactionEventType,
		ledger.TipEventType,
	} {
		subId := o.eventBus.SubscribeFunc(eventType, signal)
		if subId == 0 {
			return errLocalTxMonitorNoChangeFeed
		}
		defer o.eventBus.Unsubscribe(eventType, subId)
	}
	heldHashes, changed := o.localtxmonitorHeldHashes(slotNo, txs)
	for !changed {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		}
		changed = o.ledgerTip().Point.Slot != slotNo
		if !changed {
			current, _ := o.mempool.TransactionHashes(0)
			changed = !slices.Equal(current, heldHashes)
		}
	}
	return nil
}

// localtxmonitorHeldHashes compares the held snapshot with the mempool once,
// by slot and transaction bytes, and returns the hashes of the held
// transactions in mempool order. Later comparisons use the hashes alone,
// which identify a pooled transaction without copying its bytes.
func (o *Ouroboros) localtxmonitorHeldHashes(
	slotNo uint64,
	held []olocaltxmonitor.TxAndEraId,
) ([]string, bool) {
	if o.ledgerTip().Point.Slot != slotNo {
		return nil, true
	}
	current := o.mempool.Transactions()
	if len(current) != len(held) {
		return nil, true
	}
	hashes := make([]string, len(current))
	for i := range current {
		if current[i].Type != held[i].EraId ||
			!bytes.Equal(current[i].Cbor, held[i].Tx) {
			return nil, true
		}
		hashes[i] = current[i].Hash
	}
	return hashes, false
}
