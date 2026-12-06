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

// localtxmonitorAwaitEventBuffer is the per-type channel buffer of an
// AwaitAcquire's subscriptions. The events are only wake signals and the
// waiter drains them as they come, so a small buffer suffices.
const localtxmonitorAwaitEventBuffer = 16

func (o *Ouroboros) localtxmonitorServerConnOpts(
	trackActivity ...bool,
) []olocaltxmonitor.LocalTxMonitorOptionFunc {
	return []olocaltxmonitor.LocalTxMonitorOptionFunc{
		olocaltxmonitor.WithGetMempoolFunc(
			o.instrumentLocaltxmonitorGetMempool(
				o.localtxmonitorServerGetMempool,
				activityTrackingEnabled(trackActivity),
			),
		),
		olocaltxmonitor.WithAwaitMempoolFunc(
			o.localtxmonitorServerAwaitMempool,
		),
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
// lands between the comparison and the wait still delivers a wake event.
// Every event only triggers a re-comparison: an event that leaves the
// snapshot as held, such as a tip event for the same slot, keeps waiting.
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
	eventTypes := []event.EventType{
		mempool.AddTransactionEventType,
		mempool.RemoveTransactionEventType,
		ledger.TipEventType,
	}
	wakes := make([]<-chan event.Event, len(eventTypes))
	for i, eventType := range eventTypes {
		subId, ch := o.eventBus.SubscribeWithBuffer(
			eventType,
			localtxmonitorAwaitEventBuffer,
		)
		if ch == nil {
			return errLocalTxMonitorNoChangeFeed
		}
		defer o.eventBus.Unsubscribe(eventType, subId)
		wakes[i] = ch
	}
	for {
		if o.localtxmonitorSnapshotChanged(slotNo, txs) {
			return nil
		}
		var ok bool
		select {
		case <-ctx.Done():
			return ctx.Err()
		case _, ok = <-wakes[0]:
		case _, ok = <-wakes[1]:
		case _, ok = <-wakes[2]:
		}
		if !ok {
			return errLocalTxMonitorNoChangeFeed
		}
	}
}

// localtxmonitorSnapshotChanged reports whether the snapshot GetMempool would
// take now differs from the held slot and transactions.
func (o *Ouroboros) localtxmonitorSnapshotChanged(
	slotNo uint64,
	held []olocaltxmonitor.TxAndEraId,
) bool {
	if o.ledgerTip().Point.Slot != slotNo {
		return true
	}
	current := o.mempool.Transactions()
	if len(current) != len(held) {
		return true
	}
	for i := range current {
		if current[i].Type != held[i].EraId ||
			!bytes.Equal(current[i].Cbor, held[i].Tx) {
			return true
		}
	}
	return false
}
