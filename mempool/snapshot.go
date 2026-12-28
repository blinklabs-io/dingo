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

package mempool

import (
	"bytes"
	"context"
	"errors"
	"slices"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// errChainSyncPending means a chain update's rebuild committed against a
// ledger that has not applied the update yet. The pool is judged again when
// the ledger settles, so that its snapshot reaches the update's tip.
var errChainSyncPending = errors.New(
	"mempool: ledger has not applied the latest chain update",
)

// Snapshot describes the pool as the reference node's LocalTxMonitor reports
// it: transactions together with the ledger tip they were judged against.
type Snapshot struct {
	// Tip is the ledger tip the transactions were judged against. It is
	// meaningful only when HaveTip is set, which needs a validator that
	// implements AppliedTipProvider.
	Tip     ochainsync.Tip
	HaveTip bool
	// Changed is closed when the snapshot changes without an
	// AddTransactionEvent or RemoveTransactionEvent: when its tip moves, or
	// when the snapshot held across a chain update is released. An empty
	// pool reports the ledger's applied tip, so its Changed is closed when
	// the ledger publishes a new tip, which needs a validator that also
	// implements TxValidationSettledProvider, or when the pool is next judged
	// against a newer tip.
	Changed <-chan struct{}
}

// heldSnapshot is the snapshot from before a chain update evicted the
// transactions its block confirmed. The pool reports it until a rebuild
// judges the pool against a ledger that has applied the block, so that the
// eviction, the removal of the transactions the block invalidated and the
// move of the tip are one change, as the reference mempool's sync with the
// ledger is.
type heldSnapshot struct {
	tip     ochainsync.Tip
	haveTip bool
	txs     []MempoolTransaction
	// untilSlot is the highest slot of a block whose confirmed transactions
	// left the pool while the snapshot was held.
	untilSlot uint64
}

// SnapshotTransactions returns the pool's snapshot and its transactions, in
// the order Transactions uses.
func (m *Mempool) SnapshotTransactions() (Snapshot, []MempoolTransaction) {
	snapshot, txs := m.readSnapshotTransactions()
	// Transaction CBOR is immutable after admission, so the bytes are cloned
	// outside the lock, as TransactionsBounded does.
	for i := range txs {
		txs[i].Cbor = slices.Clone(txs[i].Cbor)
	}
	return snapshot, txs
}

// SnapshotHashes is SnapshotTransactions for the transaction hashes alone.
func (m *Mempool) SnapshotHashes() (Snapshot, []string) {
	m.RLock()
	defer m.RUnlock()
	snapshot := m.snapshotLocked()
	if m.held != nil {
		hashes := make([]string, len(m.held.txs))
		for i := range m.held.txs {
			hashes[i] = m.held.txs[i].Hash
		}
		return snapshot, hashes
	}
	if m.dag != nil {
		hashes, err := m.dagHashesLocked(0)
		if err == nil {
			return snapshot, hashes
		}
		m.logger.Error(
			"falling back to admission order for mempool hash listing",
			"component", "mempool",
			"error", err,
		)
	}
	hashes := make([]string, len(m.transactions))
	for i, tx := range m.transactions {
		hashes[i] = tx.Hash
	}
	return snapshot, hashes
}

func (m *Mempool) readSnapshotTransactions() (Snapshot, []MempoolTransaction) {
	m.RLock()
	defer m.RUnlock()
	snapshot := m.snapshotLocked()
	if m.held != nil {
		return snapshot, slices.Clone(m.held.txs)
	}
	return snapshot, m.orderedTransactionsLocked()
}

// snapshotLocked returns the snapshot's tip and change channel. The caller
// must hold the pool lock, so that the channel is the one the next change
// after this read closes.
func (m *Mempool) snapshotLocked() Snapshot {
	tip, haveTip := m.snapshotTipLocked()
	return Snapshot{
		Tip:     tip,
		HaveTip: haveTip,
		Changed: m.snapshotChangedChan(),
	}
}

// orderedTransactionsLocked copies the pool's transaction headers in the
// order Transactions uses. The caller must hold the pool lock.
func (m *Mempool) orderedTransactionsLocked() []MempoolTransaction {
	if m.dag != nil {
		txs, err := m.dagSnapshotLocked(0, 0)
		if err == nil {
			return txs
		}
		m.logger.Error(
			"falling back to admission order for mempool snapshot",
			"component", "mempool",
			"error", err,
		)
	}
	txs := make([]MempoolTransaction, len(m.transactions))
	for i, tx := range m.transactions {
		txs[i] = *tx
	}
	return txs
}

// snapshotTipLocked returns the tip the reported transactions were judged
// against. An empty pool holds nothing a tip could contradict, so it reports
// the ledger's applied tip, as the ledger shows it to readers. The caller
// must hold the pool lock.
func (m *Mempool) snapshotTipLocked() (ochainsync.Tip, bool) {
	if m.held != nil {
		return m.held.tip, m.held.haveTip
	}
	if m.haveSyncedTip && len(m.transactions) > 0 {
		return m.syncedTip, true
	}
	provider, ok := m.validator.(AppliedTipProvider)
	if !ok {
		return ochainsync.Tip{}, false
	}
	if visible, ok := m.validator.(VisibleTipProvider); ok {
		return visible.VisibleTip(), true
	}
	return provider.Tip(), true
}

// snapshotChangedChan returns the channel the next snapshot change closes.
func (m *Mempool) snapshotChangedChan() <-chan struct{} {
	m.snapshotMu.Lock()
	defer m.snapshotMu.Unlock()
	if m.snapshotChanged == nil {
		m.snapshotChanged = make(chan struct{})
	}
	return m.snapshotChanged
}

func (m *Mempool) notifySnapshotChanged() {
	m.snapshotMu.Lock()
	defer m.snapshotMu.Unlock()
	if m.snapshotChanged != nil {
		close(m.snapshotChanged)
		m.snapshotChanged = nil
	}
}

func (m *Mempool) noteChainTarget(point ocommon.Point, rollback bool) {
	m.Lock()
	defer m.Unlock()
	m.noteChainTargetLocked(point, rollback)
}

// noteChainTargetLocked records the point a chain update moved the chain to.
// A rollback also lowers the slot a held snapshot waits for: the block whose
// confirmations it hides may never be applied. The caller must hold the pool
// write lock.
func (m *Mempool) noteChainTargetLocked(point ocommon.Point, rollback bool) {
	m.chainTarget = ocommon.Point{
		Slot: point.Slot,
		Hash: slices.Clone(point.Hash),
	}
	m.haveChainTarget = true
	if rollback && m.held != nil && m.held.untilSlot > point.Slot {
		m.held.untilSlot = point.Slot
	}
}

// holdSnapshotLocked holds the current snapshot before confirmed
// transactions of a block at slot leave the pool. It does nothing without an
// applied tip to report. The caller must hold the pool write lock.
func (m *Mempool) holdSnapshotLocked(slot uint64) {
	if _, ok := m.validator.(AppliedTipProvider); !ok {
		return
	}
	if m.held != nil {
		m.held.untilSlot = max(m.held.untilSlot, slot)
		return
	}
	tip, haveTip := m.snapshotTipLocked()
	m.held = &heldSnapshot{
		tip:       tip,
		haveTip:   haveTip,
		txs:       m.orderedTransactionsLocked(),
		untilSlot: slot,
	}
}

// holdSnapshotForConfirmedLocked holds the snapshot before the pooled
// transactions among confirmed, which maps a hash to its block's slot, leave
// the pool. The caller must hold the pool write lock.
func (m *Mempool) holdSnapshotForConfirmedLocked(confirmed map[string]uint64) {
	var (
		slot   uint64
		pooled bool
	)
	for hash, blockSlot := range confirmed {
		if _, ok := m.txByHash[hash]; ok {
			pooled = true
			slot = max(slot, blockSlot)
		}
	}
	if pooled {
		m.holdSnapshotLocked(slot)
	}
}

// noteSyncedTipLocked records the applied tip a rebuild or an admission into
// an empty pool judged the pool against, and releases a held snapshot the
// tip covers. Called inside the validation session's commit, the applied tip
// is the session's. It reports whether the snapshot changed in a way no
// transaction event signals. The caller must hold the pool write lock.
func (m *Mempool) noteSyncedTipLocked() bool {
	provider, ok := m.validator.(AppliedTipProvider)
	if !ok {
		return false
	}
	// An empty pool's snapshot reads the ledger's live tip, which may have
	// moved since the pool was last judged, so the tip last reported is the
	// one a reader may hold. It is not syncedTip: during a fork switch an
	// empty pool reports the tip from before the switch while it is judged
	// at the fork's ancestor.
	before, _ := m.snapshotTipLocked()
	if m.held == nil && m.haveReportedTip {
		before = m.reportedTip
	}
	m.syncedTip = provider.Tip()
	m.haveSyncedTip = true
	released := false
	if m.held != nil && m.chainAppliedLocked() &&
		m.syncedTip.Point.Slot >= m.held.untilSlot {
		m.held = nil
		released = true
	}
	after, _ := m.snapshotTipLocked()
	m.reportedTip = after
	m.haveReportedTip = true
	return released || !samePoint(before.Point, after.Point)
}

// syncedTipStaleLocked reports whether the pool's transactions were judged
// against an older tip than the ledger's applied one, while the snapshot
// reports them at that older tip. A transaction admitted now would be judged
// at the newer tip and listed under the older one, so the pool is judged
// again first. Called inside the validation session's commit, the applied
// tip is the session's. The caller must hold the pool lock.
func (m *Mempool) syncedTipStaleLocked() bool {
	if m.held != nil || !m.haveSyncedTip || len(m.transactions) == 0 {
		return false
	}
	provider, ok := m.validator.(AppliedTipProvider)
	if !ok {
		return false
	}
	return !samePoint(provider.Tip().Point, m.syncedTip.Point)
}

// followAppliedTip records each tip the ledger publishes through published
// while the pool is empty: an empty pool's snapshot reports the ledger's
// applied tip, and its Changed must close when that tip moves, with or
// without a rebuild. Start passes the validator when it implements both
// AppliedTipProvider and TxValidationSettledProvider, and nil otherwise. It
// returns when ctx is done or the pool stops.
func (m *Mempool) followAppliedTip(
	ctx context.Context,
	published TxValidationSettledProvider,
) {
	if published == nil {
		return
	}
	for {
		next := published.TxValidationSettledChan()
		m.noteEmptyPoolTip()
		select {
		case <-next:
		case <-ctx.Done():
			return
		case <-m.done:
			return
		}
	}
}

// noteEmptyPoolTip records the ledger's applied tip as the tip an empty pool
// was judged against, which holds nothing the tip could contradict, and
// signals the move when it differs from the recorded one.
func (m *Mempool) noteEmptyPoolTip() {
	m.Lock()
	defer m.Unlock()
	m.noteEmptyPoolTipLocked()
}

// noteEmptyPoolTipLocked is noteEmptyPoolTip with the pool write lock held.
func (m *Mempool) noteEmptyPoolTipLocked() {
	if m.stopped || m.held != nil || len(m.transactions) > 0 {
		return
	}
	if m.noteSyncedTipLocked() {
		m.notifySnapshotChanged()
	}
}

// chainSyncedLocked reports whether the pool was last judged at or past the
// latest chain update. A tip past it means the ledger applied updates the
// pool has yet to see, which arrive as further chain updates. The caller
// must hold the pool lock.
func (m *Mempool) chainSyncedLocked() bool {
	if !m.haveChainTarget {
		return true
	}
	if !m.haveSyncedTip {
		return false
	}
	return m.syncedTip.Point.Slot > m.chainTarget.Slot ||
		samePoint(m.syncedTip.Point, m.chainTarget)
}

// chainAppliedLocked reports whether the pool was last judged at exactly the
// point of the latest chain update it has seen. Only then is the ledger's
// chain the one whose confirmations the pool evicted: a tip past that point
// may be on a fork whose rollback of the confirming block the pool has yet
// to see. The caller must hold the pool lock.
func (m *Mempool) chainAppliedLocked() bool {
	if !m.haveChainTarget {
		return true
	}
	return m.haveSyncedTip && samePoint(m.syncedTip.Point, m.chainTarget)
}

// chainSyncPending reports whether the pool's snapshot still waits for a
// rebuild against a ledger that has applied the latest chain update.
func (m *Mempool) chainSyncPending() bool {
	if _, ok := m.validator.(AppliedTipProvider); !ok {
		return false
	}
	m.RLock()
	defer m.RUnlock()
	if m.stopped {
		return false
	}
	if m.held != nil {
		return true
	}
	return len(m.transactions) > 0 && !m.chainSyncedLocked()
}

func samePoint(a, b ocommon.Point) bool {
	return a.Slot == b.Slot && bytes.Equal(a.Hash, b.Hash)
}
