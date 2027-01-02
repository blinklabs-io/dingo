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

package badgerutxo

import (
	"errors"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// ErrSnapshotReleased is returned by a read of a snapshot after Release.
var ErrSnapshotReleased = errors.New("badgerutxo: snapshot released")

// ErrBootstrapIncomplete reports a store whose bootstrap did not finish: its
// contents are part written and no count, tip or format says otherwise. Only a
// new Bootstrap, or Reset, clears it.
var ErrBootstrapIncomplete = errors.New(
	"badgerutxo: a bootstrap of the set did not finish, so its contents are partial",
)

// ErrSnapshotReadOnly is returned by a write through a snapshot.
var ErrSnapshotReadOnly = errors.New("badgerutxo: snapshot is read-only")

// snapshot is one Badger read transaction shared by every read of a
// snapshot Store. A read-only transaction is safe for concurrent reads; what
// is not is Discard racing one, so release waits for the reads in flight.
type snapshot struct {
	txn *badger.Txn

	mu     sync.Mutex
	idle   *sync.Cond
	active int
	closed bool
	// onReleaseWait runs when release has to wait for a read in flight.
	// Only tests set it.
	onReleaseWait func()
}

func (sn *snapshot) acquire() (*badger.Txn, error) {
	sn.mu.Lock()
	defer sn.mu.Unlock()
	if sn.closed {
		return nil, ErrSnapshotReleased
	}
	sn.active++
	return sn.txn, nil
}

func (sn *snapshot) done() {
	sn.mu.Lock()
	sn.active--
	if sn.active == 0 {
		sn.idle.Broadcast()
	}
	sn.mu.Unlock()
}

func (sn *snapshot) release() {
	sn.mu.Lock()
	defer sn.mu.Unlock()
	if sn.closed {
		return
	}
	sn.closed = true
	for sn.active > 0 {
		if sn.onReleaseWait != nil {
			sn.onReleaseWait()
		}
		sn.idle.Wait()
	}
	sn.txn.Discard()
}

// Snapshot returns a read-only Store whose reads all see the database as it
// is now: the state of every change applied before the call, and none after.
// Release it with Close; until then Badger keeps every version the snapshot
// can still read, so a snapshot is held for the duration of one job, not
// longer. A snapshot must not span a Load of any family, which drops the
// rows the snapshot reads.
func (s *Store) Snapshot() (*Store, error) {
	return s.snapshotChecked(checkBootstrapComplete)
}

// CheckpointableSnapshot is Snapshot for a reader that exports the state, such
// as an archive of the set. It refuses with ErrNotCheckpointable, or
// ErrBootstrapIncomplete, a set Checkpointable refuses, judged on the very
// transaction the snapshot reads through, so a mark set after the check cannot
// be missing from what the snapshot shows.
func (s *Store) CheckpointableSnapshot() (*Store, error) {
	return s.snapshotChecked(checkCheckpointable)
}

func (s *Store) snapshotChecked(
	check func(*badger.Txn) error,
) (*Store, error) {
	if s.snap != nil {
		return nil, ErrSnapshotReadOnly
	}
	sn := &snapshot{txn: s.beginRead()}
	if err := check(sn.txn); err != nil {
		sn.txn.Discard()
		return nil, err
	}
	sn.idle = sync.NewCond(&sn.mu)
	return &Store{
		db: s.db, agg: s.agg, indexer: s.indexer, snap: sn,
		availableBytes: s.availableBytes,
	}, nil
}

// view runs fn on the snapshot's transaction, or on a fresh read
// transaction of the database.
func (s *Store) view(fn func(txn *badger.Txn) error) error {
	return s.viewMode(true, fn)
}

// viewRaw is view without the bootstrap check, for the reads that report it.
func (s *Store) viewRaw(fn func(txn *badger.Txn) error) error {
	return s.viewMode(false, fn)
}

func (s *Store) viewMode(guard bool, fn func(txn *badger.Txn) error) error {
	if s.snap == nil {
		txn := s.beginRead()
		defer txn.Discard()
		if guard {
			if err := checkBootstrapComplete(txn); err != nil {
				return err
			}
		}
		return fn(txn)
	}
	txn, err := s.snap.acquire()
	if err != nil {
		return err
	}
	defer s.snap.done()
	return fn(txn)
}

// readTxn opens a read transaction the caller discards. A snapshot has no
// transaction to hand out.
func (s *Store) readTxn() (*badger.Txn, error) {
	if s.snap != nil {
		return nil, ErrSnapshotReadOnly
	}
	return s.beginRead(), nil
}

// lockForChunked takes gate for a chunked batch. viewMu is held from before
// gate is requested until openPreApplyView has published the view, so a read
// that starts in between waits for the view, not for the batch.
func (s *Store) lockForChunked() {
	s.viewMu.Lock()
	s.gate.Lock()
}

// openPreApplyView opens the transaction the pool stake snapshot and epoch
// summary reads use while a chunked batch is part written, and publishes it.
// The caller took gate with lockForChunked, so no earlier chunked batch is
// part written and the transaction reads the set as it was before this one.
func (s *Store) openPreApplyView() *snapshot {
	sn := &snapshot{txn: s.db.NewTransaction(false)}
	sn.idle = sync.NewCond(&sn.mu)
	s.preApply.Store(sn)
	s.viewMu.Unlock()
	return sn
}

// endChunked releases gate, then drops sn. A read that starts while sn is
// drained begins its own transaction, or takes a later batch's view, and
// does not wait for the drain; one that already holds sn finishes first.
func (s *Store) endChunked(sn *snapshot) {
	s.gate.Unlock()
	s.preApply.CompareAndSwap(sn, nil)
	sn.release()
}

// viewUnlessChunked is view for the reads that must not wait for a chunked
// batch: while one is part written they read the set as it was before it.
func (s *Store) viewUnlessChunked(fn func(txn *badger.Txn) error) error {
	if s.snap != nil {
		return s.view(fn)
	}
	for {
		sn, txn := s.beginUnlessChunked()
		if sn == nil {
			defer txn.Discard()
			if err := checkBootstrapComplete(txn); err != nil {
				return err
			}
			return fn(txn)
		}
		if txn, err := sn.acquire(); err == nil {
			defer sn.done()
			if err := checkBootstrapComplete(txn); err != nil {
				return err
			}
			return fn(txn)
		}
		// The view was dropped after it was read; it no longer is
		// published, so the next pass finds the next one or none.
	}
}

// beginUnlessChunked returns the published pre-apply view, or a new read
// transaction when none is. viewMu is held across the choice, so a batch is
// either not yet taking gate or has published its view.
func (s *Store) beginUnlessChunked() (*snapshot, *badger.Txn) {
	if hook := s.onReadBlocked; hook == nil {
		s.viewMu.RLock()
	} else if !s.viewMu.TryRLock() {
		hook()
		s.viewMu.RLock()
	}
	defer s.viewMu.RUnlock()
	if sn := s.preApply.Load(); sn != nil {
		return sn, nil
	}
	return nil, s.beginRead()
}

// beginRead starts a read transaction once no chunked batch is part
// written. The transaction then reads its own version, so the wait covers
// only its start.
func (s *Store) beginRead() *badger.Txn {
	// Only a hooked read tries the lock first, so a read with no hook takes
	// gate exactly as RLock alone does.
	if hook := s.onReadBlocked; hook == nil {
		s.gate.RLock()
	} else if !s.gate.TryRLock() {
		hook()
		s.gate.RLock()
	}
	defer s.gate.RUnlock()
	return s.db.NewTransaction(false)
}

func (s *Store) update(fn func(txn *badger.Txn) error) error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	return s.db.Update(func(txn *badger.Txn) error {
		if err := checkBootstrapComplete(txn); err != nil {
			return err
		}
		lt, err := s.beginLate(txn)
		if err != nil {
			return err
		}
		defer lateTxns.Delete(txn)
		pt, err := s.beginPower(txn)
		if err != nil {
			return err
		}
		if pt == nil {
			if err := fn(txn); err != nil {
				return err
			}
			return lt.finish(txn)
		}
		powerTxns.Store(txn, pt)
		defer powerTxns.Delete(txn)
		if err := fn(txn); err != nil {
			return err
		}
		if err := pt.finish(txn); err != nil {
			return err
		}
		return lt.finish(txn)
	})
}

// updateRaw is update without the bootstrap check, for Bootstrap itself.
func (s *Store) updateRaw(fn func(txn *badger.Txn) error) error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	return s.db.Update(fn)
}

func checkBootstrapComplete(txn *badger.Txn) error {
	_, err := txn.Get(bootstrapKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return ErrBootstrapIncomplete
}

// BootstrapIncomplete reports whether a bootstrap began and did not finish.
func (s *Store) BootstrapIncomplete() (bool, error) {
	err := s.viewRaw(checkBootstrapComplete)
	if errors.Is(err, ErrBootstrapIncomplete) {
		return true, nil
	}
	return false, err
}

func (s *Store) dropPrefix(prefixes ...[]byte) error {
	if err := s.checkLoadAllowed(prefixes...); err != nil {
		return err
	}
	return s.dropPrefixAlways(prefixes...)
}

// checkLoadAllowed returns ErrLoadsRefused when RefuseLoads was called and a
// row family under prefixes is held. A load runs it before changing anything.
func (s *Store) checkLoadAllowed(prefixes ...[]byte) error {
	if !s.loadsRefused.Load() {
		return nil
	}
	var held bool
	err := s.view(func(txn *badger.Txn) error {
		for _, p := range prefixes {
			if !loadRefused(p) {
				continue
			}
			opts := badger.DefaultIteratorOptions
			opts.PrefetchValues = false
			opts.Prefix = p
			it := txn.NewIterator(opts)
			it.Rewind()
			held = held || it.Valid()
			it.Close()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if held {
		return ErrLoadsRefused
	}
	return nil
}

// dropPrefixAlways is dropPrefix for a rebuild, which replaces the whole
// store rather than reload one family from a source that may be gone.
func (s *Store) dropPrefixAlways(prefixes ...[]byte) error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	// A load leaves the dropped families without history before the tip.
	var floor uint64
	if err := s.view(func(txn *badger.Txn) error {
		tip, ok, err := readTip(txn)
		if ok {
			floor = tip.Slot + 1
		}
		return err
	}); err != nil {
		return err
	}
	if err := s.raiseJournalFloor(floor); err != nil {
		return err
	}
	for _, p := range prefixes {
		if len(p) > 0 && !rollsBackWithoutJournal(p[0]) {
			if err := s.raiseFloor(loadFloorKey, floor); err != nil {
				return err
			}
			break
		}
	}
	if err := s.clearPruneCursors(prefixes...); err != nil {
		return err
	}
	return s.db.DropPrefix(prefixes...)
}

// newWriteBatch panics on a snapshot: every path that writes a batch is a
// writer, which the ledger never reaches through a snapshot.
func (s *Store) newWriteBatch() *badger.WriteBatch {
	if s.snap != nil {
		panic(ErrSnapshotReadOnly)
	}
	return s.db.NewWriteBatch()
}

// rollsBackWithoutJournal reports whether a rollback restores the family under
// tag without its state journal entries: it deletes the rows after the target
// by slot, or the load writes the tombstones that stand for the earlier rows.
// The reward output rows are listed because a load of them writes no entry,
// and a tombstone or absent entry per row could not restore a row folded after
// the target, which the load omits; a rollback below a load keeps them as
// loaded.
func rollsBackWithoutJournal(tag byte) bool {
	switch tag {
	case NonceTag, EpochTag, SnapshotTag, SummaryTag, NetworkStateTag,
		DonationTag, PParamsTag, PParamsSlotTag, RewardRecordTag,
		RewardStakeInputTag, RewardPoolInputTag, RewardSnapshotTag,
		RewardPotsTag, RewardDerivedTag, RewardCursorTag,
		RewardOutputTag, RewardEpochTag, RewardRoundTag, RewardPostSnapTag,
		ImportedBlocksTag, InactivityTag, RatifyPendingTag:
		return true
	}
	return false
}

// journaledFamilyTags are the row families a rollback restores through the
// state journal and that a load writes with no entries before the tip. The
// DRep dormancy counter and the reward block counts are not listed: each is a
// row every set holds, so it would mark every load, and a rollback below a
// load is accepted today.
var journaledFamilyTags = []byte{
	AccountTag, AccountPoolTag, AccountDRepTag, DRepTag, DRepLinkTag,
	PoolTag, PoolHistoryTag, StakeHistoryTag, DRepDepositTag,
	OpCertTag, GenesisDelegationTag, MIRCertTag, CommitteeMemberTag,
	CommitteeQuorumTag, ConstitutionTag, HotAuthTag, ResignTag, ProposalTag,
	VoteTag, PParamUpdateTag, ImportBaselineTag, WitnessTag, ClosureUtxoTag,
	DelegationTag, TxIndexTag, RewardStakeSpanTag, RewardStakeEpochTag,
	RewardStakeClosedTag, OpenSpanTag,
}
