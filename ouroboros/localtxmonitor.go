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
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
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
		olocaltxmonitor.WithGetMempoolCapacityFunc(
			o.localtxmonitorServerGetMempoolCapacity,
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
	capacity := o.mempool.CapacityBytes()
	if capacity < 0 || capacity > math.MaxUint32 {
		return 0, 0, nil, fmt.Errorf(
			"mempool capacity %d cannot be represented by LocalTxMonitor",
			capacity,
		)
	}
	slot, mempoolTxs, _ := o.localtxmonitorSnapshot()
	retTxs := make([]olocaltxmonitor.TxAndEraId, len(mempoolTxs))
	for i := range mempoolTxs {
		retTxs[i] = olocaltxmonitor.TxAndEraId{
			EraId:                 mempoolTxs[i].Type,
			Tx:                    mempoolTxs[i].Cbor,
			ExUnitsMemory:         mempoolTxs[i].ExUnitsMemory,
			ExUnitsSteps:          mempoolTxs[i].ExUnitsSteps,
			ReferenceScriptsBytes: mempoolTxs[i].ReferenceScriptsBytes,
		}
	}
	return slot, uint32(
		capacity,
	), retTxs, nil // #nosec G115 -- range checked above
}

// localtxmonitorSnapshotProvider is implemented by a mempool that reports its
// transactions together with the ledger tip they were judged against, as the
// built-in mempools do.
type localtxmonitorSnapshotProvider interface {
	SnapshotTransactions() (mempool.Snapshot, []mempool.MempoolTransaction)
	SnapshotHashes() (mempool.Snapshot, []string)
}

var _ localtxmonitorSnapshotProvider = (*mempool.Mempool)(nil)

// localtxmonitorSnapshot returns the slot and transactions of the snapshot
// GetMempool takes, and a channel closed when the snapshot changes without a
// mempool transaction event, or nil. The slot comes from the mempool's own
// snapshot when it has one: the ledger tip read separately may already include
// a block whose confirmed and invalidated transactions the pool has yet to
// drop, or lag one whose confirmed transactions it already dropped.
func (o *Ouroboros) localtxmonitorSnapshot() (
	uint64,
	[]mempool.MempoolTransaction,
	<-chan struct{},
) {
	if provider, ok := o.mempool.(localtxmonitorSnapshotProvider); ok {
		snapshot, txs := provider.SnapshotTransactions()
		if snapshot.HaveTip {
			return localtxmonitorSlotAfter(snapshot.Tip), txs, snapshot.Changed
		}
		return o.localtxmonitorSnapshotSlot(), txs, snapshot.Changed
	}
	return o.localtxmonitorSnapshotSlot(), o.mempool.Transactions(), nil
}

// localtxmonitorSnapshotHashes is localtxmonitorSnapshot for the transaction
// hashes alone.
func (o *Ouroboros) localtxmonitorSnapshotHashes() (
	uint64,
	[]string,
	<-chan struct{},
) {
	if provider, ok := o.mempool.(localtxmonitorSnapshotProvider); ok {
		snapshot, hashes := provider.SnapshotHashes()
		if snapshot.HaveTip {
			return localtxmonitorSlotAfter(
				snapshot.Tip,
			), hashes, snapshot.Changed
		}
		return o.localtxmonitorSnapshotSlot(), hashes, snapshot.Changed
	}
	hashes, _ := o.mempool.TransactionHashes(0)
	return o.localtxmonitorSnapshotSlot(), hashes, nil
}

// localtxmonitorSnapshotSlot returns the slot a snapshot is taken at when the
// mempool reports no tip of its own: the slot after the ledger tip.
func (o *Ouroboros) localtxmonitorSnapshotSlot() uint64 {
	return localtxmonitorSlotAfter(o.ledgerTip())
}

// localtxmonitorSlotAfter returns the slot after tip, or 0 at origin. The
// reference node reports the slot its mempool ledger state is ticked to,
// which is this slot, and Dingo's mempool validates transactions at it too.
func localtxmonitorSlotAfter(tip ochainsync.Tip) uint64 {
	if tip.Point.Slot == 0 && len(tip.Point.Hash) == 0 {
		return 0
	}
	return tip.Point.Slot + 1
}

// localtxmonitorServerAwaitMempool serves an Acquire sent while a snapshot is
// held (AwaitAcquire): it returns once the snapshot GetMempool would take
// differs from the held one in its slot or its transactions, as the
// reference node does. There is no time limit; ctx ends the wait when the
// connection closes.
//
// The subscriptions are made before the first comparison, and each
// comparison reads the mempool's change channel together with the snapshot,
// so a change that lands between the comparison and the wait still wakes the
// waiter. The handlers only mark a pending wake, never block, and coalesce
// bursts, so a slow comparison neither holds up publishers nor lets the bus
// detach the waiter. A wake that leaves the snapshot as held, such as a tip
// event for the same slot or a transaction event while the mempool holds its
// snapshot across a chain update, keeps waiting.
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
	heldHashes, changed, snapshotChanged := o.localtxmonitorHeldHashes(
		slotNo, txs,
	)
	for !changed {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-snapshotChanged:
		}
		var (
			slot    uint64
			current []string
		)
		slot, current, snapshotChanged = o.localtxmonitorSnapshotHashes()
		changed = slot != slotNo || !slices.Equal(current, heldHashes)
	}
	return nil
}

// localtxmonitorHeldHashes compares the held snapshot with the mempool's once,
// by slot and transaction bytes, and returns the hashes of the held
// transactions in mempool order and the snapshot's change channel. Later
// comparisons use the hashes alone, which identify a pooled transaction
// without copying its bytes.
func (o *Ouroboros) localtxmonitorHeldHashes(
	slotNo uint64,
	held []olocaltxmonitor.TxAndEraId,
) ([]string, bool, <-chan struct{}) {
	slot, current, snapshotChanged := o.localtxmonitorSnapshot()
	if slot != slotNo || len(current) != len(held) {
		return nil, true, snapshotChanged
	}
	hashes := make([]string, len(current))
	for i := range current {
		if current[i].Type != held[i].EraId ||
			!bytes.Equal(current[i].Cbor, held[i].Tx) {
			return nil, true, snapshotChanged
		}
		hashes[i] = current[i].Hash
	}
	return hashes, false, snapshotChanged
}

// localtxmonitorServerGetMempoolCapacity answers the mempool's capacity in
// the measures other than transaction bytes, derived from the current
// protocol parameters and the mempool's byte capacity.
func (o *Ouroboros) localtxmonitorServerGetMempoolCapacity(
	olocaltxmonitor.CallbackContext,
) (olocaltxmonitor.MempoolCapacity, error) {
	if o.ledgerState == nil || o.mempool == nil {
		return olocaltxmonitor.MempoolCapacity{}, errLocalTxMonitorUnavailable
	}
	return localtxmonitorMeasuresCapacity(
		o.ledgerState.GetCurrentPParams(),
		o.mempool.CapacityBytes(),
	), nil
}

// blockFixedBodyOverhead is the part of a block body's size limit the
// reference node does not count as room for transactions.
const blockFixedBodyOverhead = 1024

// localtxmonitorMeasuresCapacity derives the mempool's capacity in execution
// units and reference-script bytes as the reference's computeMempoolCapacity
// does. The mempool holds a whole number of capacity units, each one block's
// limits (and, from Dijkstra, one endorser block's closure limits). The
// byte capacity sets the number of units as an operator byte capacity does
// for the reference node: rounded up to whole units of transaction bytes,
// and at least one. Eras without a limit report zero.
func localtxmonitorMeasuresCapacity(
	pparams lcommon.ProtocolParameters,
	capacityBytes int64,
) olocaltxmonitor.MempoolCapacity {
	var (
		unitBytes  uint64
		unit       olocaltxmonitor.MempoolCapacity
		blockBytes = func(maxBlockBodySize uint) uint64 {
			return uint64(max(maxBlockBodySize, blockFixedBodyOverhead)) -
				blockFixedBodyOverhead
		}
		exUnits = func(units lcommon.ExUnits) (uint64, uint64) {
			return uint64(max(units.Memory, 0)), uint64(max(units.Steps, 0))
		}
	)
	switch pp := pparams.(type) {
	case *alonzo.AlonzoProtocolParameters:
		if pp == nil {
			return olocaltxmonitor.MempoolCapacity{}
		}
		unitBytes = blockBytes(pp.MaxBlockBodySize)
		unit.ExUnitsMemory, unit.ExUnitsSteps = exUnits(pp.MaxBlockExUnits)
	case *babbage.BabbageProtocolParameters:
		if pp == nil {
			return olocaltxmonitor.MempoolCapacity{}
		}
		unitBytes = blockBytes(pp.MaxBlockBodySize)
		unit.ExUnitsMemory, unit.ExUnitsSteps = exUnits(pp.MaxBlockExUnits)
	case *conway.ConwayProtocolParameters:
		if pp == nil {
			return olocaltxmonitor.MempoolCapacity{}
		}
		unitBytes = blockBytes(pp.MaxBlockBodySize)
		unit.ExUnitsMemory, unit.ExUnitsSteps = exUnits(pp.MaxBlockExUnits)
		// Conway's per-block reference-script limit is a ledger constant,
		// not a protocol parameter.
		unit.ReferenceScriptsBytes = conway.MaxRefScriptSizePerBlock
	case *dijkstra.DijkstraProtocolParameters:
		if pp == nil {
			return olocaltxmonitor.MempoolCapacity{}
		}
		blockMem, blockSteps := exUnits(pp.MaxBlockExUnits)
		ebMem, ebSteps := exUnits(pp.MaxEndorserBlockExUnits)
		unitBytes = blockBytes(pp.MaxBlockBodySize) +
			uint64(pp.MaxEndorserBlockTxsSize)
		unit = olocaltxmonitor.MempoolCapacity{
			ExUnitsMemory: saturatingAddUint64(blockMem, ebMem),
			ExUnitsSteps:  saturatingAddUint64(blockSteps, ebSteps),
			ReferenceScriptsBytes: uint64(pp.MaxRefScriptSizePerBlock) +
				uint64(pp.MaxRefScriptSizePerEndorserBlock),
		}
	default:
		return olocaltxmonitor.MempoolCapacity{}
	}
	units := uint64(1)
	if unitBytes > 0 && capacityBytes > 0 {
		units = max(1, (uint64(capacityBytes)+unitBytes-1)/unitBytes)
	}
	return olocaltxmonitor.MempoolCapacity{
		ExUnitsMemory: saturatingMulUint64(unit.ExUnitsMemory, units),
		ExUnitsSteps:  saturatingMulUint64(unit.ExUnitsSteps, units),
		ReferenceScriptsBytes: saturatingMulUint64(
			unit.ReferenceScriptsBytes,
			units,
		),
	}
}

func saturatingAddUint64(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func saturatingMulUint64(a, b uint64) uint64 {
	if a != 0 && b > math.MaxUint64/a {
		return math.MaxUint64
	}
	return a * b
}
