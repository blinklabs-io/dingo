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
	"bytes"
	"cmp"
	"errors"
	"math"
	"slices"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
)

// EpochStateReader serves epoch and pool stake snapshot rows from a live
// UTxO set that keeps epoch state.
type EpochStateReader interface {
	// EpochStateLoaded reports whether the reader holds every epoch and
	// snapshot row; until it does, the set does not serve the reads.
	EpochStateLoaded() (bool, error)
	Epochs() ([]models.Epoch, error)
	// EraSwitch returns the recorded mid-epoch era switch, or nil.
	EraSwitch() (*database.MidEpochEraSwitch, error)
	// PoolStakeSnapshots returns epoch's snapshot rows of typ in pool
	// order. A positive limit stops the read after that many rows.
	PoolStakeSnapshots(
		epoch uint64,
		typ string,
		limit int,
	) ([]*models.PoolStakeSnapshot, error)
	// PoolStakeSnapshot returns epoch's snapshot row of typ for one pool,
	// or nil when the reader holds none, without reading the other rows.
	PoolStakeSnapshot(
		epoch uint64,
		typ string,
		poolKeyHash []byte,
	) (*models.PoolStakeSnapshot, error)
}

// epochStateOps is what one staged batch does to the epoch state, in the
// order the set applies it.
type epochStateOps struct {
	rollbackTo *uint64
	epochs     []models.Epoch
	snapshots  []SnapshotChange
	summaries  []models.EpochSummary
	eraSwitch  *database.MidEpochEraSwitch
	// networkStates and donations are written after the rollback.
	networkStates []models.NetworkState
	donations     []models.NetworkDonation
	pparams       []models.PParams
	accounts      []AccountChange
	rewardRecords []RewardRecord
	dreps         []DRepChange
	drepLinks     []DRepLinkChange
	dormancy      []DormancyChange
	pools         []PoolChange
	poolEvents    []PoolEventChange
	stakeEvents   []StakeEventChange
	delegations   []DelegationEventChange
	drepDeposits  []DRepDepositChange
	genesisDelegs []models.GenesisDelegation
	mirCerts      []MIRCert
	rewardOutputs []RewardOutputChange
	rewardRounds  []RewardRoundChange
	postSnapshot  []PostSnapshotCredit
	opCerts       []OpCertChange
	rewardBlocks  []RewardBlockChange
	rewardInputs  []RewardInputChange
	rewardDerived []RewardDerivedChange
	committee     []CommitteeChange
	proposals     []ProposalChange
	votes         []VoteChange
	pparamUpdates []PParamUpdateChange
	syncMarkers   []SyncMarkerChange
	stateMarks    []StateMarkChange

	importBaselines []ImportBaselineChange
	witnesses       []WitnessChange
}

// epochStateOpsOf returns views of batch's epoch state changes as they stand.
// A batch's slices are only ever appended to, so a view clipped to its
// current length keeps showing the same changes while later stages append
// past it, and a reader's append to a view cannot write into the batch.
// Copying them instead made every staged read cost as much as everything its
// transaction had staged: a boundary that stages a reward output for each
// delegator while reading each delegator's account went quadratic. The
// caller holds utxoSetMu.
func epochStateOpsOf(batch *utxoSetBatch) epochStateOps {
	n := nonceOpsOf(batch)
	return epochStateOps{
		rollbackTo: n.rollbackTo,
		epochs:     slices.Clip(batch.epochs),
		snapshots:  slices.Clip(batch.snapshots),
		summaries:  slices.Clip(batch.summaries),
		eraSwitch:  batch.eraSwitch,

		networkStates: slices.Clip(batch.networkStates),
		donations:     slices.Clip(batch.donations),
		pparams:       slices.Clip(batch.pparams),
		accounts:      slices.Clip(batch.accounts),
		rewardRecords: slices.Clip(batch.rewardRecords),
		dreps:         slices.Clip(batch.dreps),
		drepLinks:     slices.Clip(batch.drepLinks),
		dormancy:      slices.Clip(batch.dormancy),
		pools:         slices.Clip(batch.pools),
		poolEvents:    slices.Clip(batch.poolEvents),
		stakeEvents:   slices.Clip(batch.stakeEvents),
		delegations:   slices.Clip(batch.delegations),
		drepDeposits:  slices.Clip(batch.drepDeposits),
		genesisDelegs: slices.Clip(batch.genesisDelegs),
		mirCerts:      slices.Clip(batch.mirCerts),
		rewardOutputs: slices.Clip(batch.rewardOutputs),
		rewardRounds:  slices.Clip(batch.rewardRounds),
		postSnapshot:  slices.Clip(batch.postSnapshot),
		opCerts:       slices.Clip(batch.opCerts),
		rewardBlocks:  slices.Clip(batch.rewardBlocks),
		rewardInputs:  slices.Clip(batch.rewardInputs),
		rewardDerived: slices.Clip(batch.rewardDerived),
		committee:     slices.Clip(batch.committee),
		proposals:     slices.Clip(batch.proposals),
		votes:         slices.Clip(batch.votes),
		pparamUpdates: slices.Clip(batch.pparamUpdates),
		syncMarkers:   slices.Clip(batch.syncMarkers),
		stateMarks:    slices.Clip(batch.stateMarks),

		importBaselines: slices.Clip(batch.importBaselines),
		witnesses:       slices.Clip(batch.witnesses),
	}
}

// stagedBatchesSeenBy returns the batches txn sees, oldest first: its own
// batch and the committed batches not yet applied, or its pin's batches. The
// caller holds utxoSetApplyMu for reading.
func (ls *LedgerState) stagedBatchesSeenBy(txn ledgerdb.Txn) []*utxoSetBatch {
	var own *utxoSetBatch
	if txn != nil {
		ls.utxoSetMu.Lock()
		own = ls.utxoSetBatches[txn]
		ls.utxoSetMu.Unlock()
	}
	return ls.utxoSetBatchesSeenBy(ls.pinOf(txn), own)
}

// stagedEpochStateOps returns the epoch state changes of the batches txn
// sees, in staging order. The caller holds utxoSetApplyMu for reading.
func (ls *LedgerState) stagedEpochStateOps(txn ledgerdb.Txn) []epochStateOps {
	batches := ls.stagedBatchesSeenBy(txn)
	ls.utxoSetMu.Lock()
	defer ls.utxoSetMu.Unlock()
	ops := make([]epochStateOps, 0, len(batches))
	for _, b := range batches {
		ops = append(ops, epochStateOpsOf(b))
	}
	return ops
}

// epochStateView is the set's epoch rows with staged batches applied.
func (ls *LedgerState) epochStateView(
	r EpochStateReader,
	txn ledgerdb.Txn,
) (map[uint64]models.Epoch, error) {
	view, _, err := ls.epochStateViewWithSwitch(r, txn)
	return view, err
}

// epochStateViewWithSwitch is epochStateView and the era switch record as txn
// sees it: the set's, replaced by a staged switch and dropped by a staged
// rollback past its block.
func (ls *LedgerState) epochStateViewWithSwitch(
	r EpochStateReader,
	txn ledgerdb.Txn,
) (map[uint64]models.Epoch, *database.MidEpochEraSwitch, error) {
	ls.utxoSetApplyMu.RLock()
	defer ls.utxoSetApplyMu.RUnlock()
	ops := ls.stagedEpochStateOps(txn)
	rows, err := r.Epochs()
	if err != nil {
		return nil, nil, err
	}
	sw, err := r.EraSwitch()
	if err != nil {
		return nil, nil, err
	}
	view := make(map[uint64]models.Epoch, len(rows))
	for _, e := range rows {
		view[e.EpochId] = e
	}
	for _, o := range ops {
		if o.rollbackTo != nil {
			for id, e := range view {
				if e.StartSlot > *o.rollbackTo {
					delete(view, id)
				}
			}
			// As the store does, a rollback past the switch's block gives
			// the epoch it switched its source era back.
			if sw != nil && sw.Slot > *o.rollbackTo {
				if e, ok := view[sw.Epoch]; ok && e.EraId == sw.ToEra {
					e.EraId = sw.FromEra
					view[sw.Epoch] = e
				}
				sw = nil
			}
		}
		for _, e := range o.epochs {
			view[e.EpochId] = e
		}
		if o.eraSwitch != nil {
			sw = o.eraSwitch
		}
	}
	return view, sw, nil
}

func sortedEpochs(view map[uint64]models.Epoch, keep func(models.Epoch) bool) []models.Epoch {
	out := make([]models.Epoch, 0, len(view))
	for _, e := range view {
		if keep == nil || keep(e) {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b models.Epoch) int {
		return cmp.Compare(a.EpochId, b.EpochId)
	})
	return out
}

// rollbackEpochStarts drops the epochs that start after slot from starts and
// returns the newest epoch left. Snapshots and summaries of later epochs go
// with the rollback, and are kept when no epoch row is left.
func rollbackEpochStarts(
	starts map[uint64]uint64,
	slot uint64,
) (uint64, bool) {
	var newest uint64
	found := false
	for id, start := range starts {
		if start > slot {
			delete(starts, id)
		} else if !found || id > newest {
			newest, found = id, true
		}
	}
	return newest, found
}

// stagedRollbackEpochStarts maps each epoch the set holds to its start slot
// when ops stage a rollback, and is empty otherwise. Only a rollback reads the
// starts, and Epochs decodes every epoch row, so a read with none staged must
// not pay for it once per epoch it is asked about.
func stagedRollbackEpochStarts(
	r EpochStateReader,
	ops []epochStateOps,
) (map[uint64]uint64, error) {
	if !slices.ContainsFunc(ops, func(o epochStateOps) bool {
		return o.rollbackTo != nil
	}) {
		return map[uint64]uint64{}, nil
	}
	epochs, err := r.Epochs()
	if err != nil {
		return nil, err
	}
	starts := make(map[uint64]uint64, len(epochs))
	for _, e := range epochs {
		starts[e.EpochId] = e.StartSlot
	}
	return starts, nil
}

// snapshotView is epoch's snapshot rows of typ as txn sees the set, in pool
// order. A positive limit returns only the first limit rows and reads no more
// than that many from the set: a row among the first limit of the view is
// either staged or among the first limit the set holds.
func (ls *LedgerState) snapshotView(
	r EpochStateReader,
	txn ledgerdb.Txn,
	epoch uint64,
	typ string,
	limit int,
) ([]*models.PoolStakeSnapshot, error) {
	ls.utxoSetApplyMu.RLock()
	defer ls.utxoSetApplyMu.RUnlock()
	return ls.snapshotViewLocked(r, txn, epoch, typ, limit)
}

// snapshotViewLocked is snapshotView for a caller holding utxoSetApplyMu for
// reading.
func (ls *LedgerState) snapshotViewLocked(
	r EpochStateReader,
	txn ledgerdb.Txn,
	epoch uint64,
	typ string,
	limit int,
) ([]*models.PoolStakeSnapshot, error) {
	ops := ls.stagedEpochStateOps(txn)
	rows, err := r.PoolStakeSnapshots(epoch, typ, limit)
	if err != nil {
		return nil, err
	}
	starts, err := stagedRollbackEpochStarts(r, ops)
	if err != nil {
		return nil, err
	}
	view := make(map[string]*models.PoolStakeSnapshot, len(rows))
	for _, s := range rows {
		view[string(s.PoolKeyHash)] = s
	}
	applyStagedSnapshotOps(view, ops, starts, epoch, typ, nil)
	out := make([]*models.PoolStakeSnapshot, 0, len(view))
	for _, s := range view {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b *models.PoolStakeSnapshot) int {
		return bytes.Compare(a.PoolKeyHash, b.PoolKeyHash)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// applyStagedSnapshotOps applies the staged batches' snapshot changes for
// epoch and typ to view, in the order the set applies them. starts maps the
// epochs the set holds to their start slots when a rollback is staged. A
// non-nil poolKeyHash keeps only that pool's row, so a view seeded with one
// pool's row ends as that pool's entry of the full view.
func applyStagedSnapshotOps(
	view map[string]*models.PoolStakeSnapshot,
	ops []epochStateOps,
	starts map[uint64]uint64,
	epoch uint64,
	typ string,
	poolKeyHash []byte,
) {
	for _, o := range ops {
		if o.rollbackTo != nil {
			// The rollback leaves the epochs that start at or before it;
			// snapshots of later epochs than the newest of those go.
			newest, found := rollbackEpochStarts(starts, *o.rollbackTo)
			if found && epoch > newest {
				clear(view)
			}
		}
		for _, e := range o.epochs {
			starts[e.EpochId] = e.StartSlot
		}
		for _, c := range o.snapshots {
			switch c.Kind {
			case SnapshotSave:
				if c.Snapshot.Epoch == epoch &&
					c.Snapshot.SnapshotType == typ &&
					(poolKeyHash == nil ||
						bytes.Equal(c.Snapshot.PoolKeyHash, poolKeyHash)) {
					s := *c.Snapshot
					view[string(s.PoolKeyHash)] = &s
				}
			case SnapshotDeleteForEpoch:
				if c.Epoch == epoch && c.Type == typ {
					clear(view)
				}
			case SnapshotDeleteBeforeEpoch:
				if epoch < c.Epoch {
					clear(view)
				}
			}
		}
	}
}

// readStableOfApplies runs read, which lays staged batches over a row of the
// set, without utxoSetApplyMu, which a commit's apply holds exclusively for as
// long as the set takes to write it. read lists the staged batches before it
// reads the set, and an apply drops a batch from them only after the set has
// it, so a batch read lists that the set already holds is applied over its own
// rows again: a row put, or a delete of rows by epoch, type or rollback slot,
// ends in the state its last change in the list left. That holds only while
// no later commit has applied since the listing, because the set would then
// hold a row newer than the listed batch wrote, which replaying the batch
// overwrites or deletes. utxoSetApplies is raised before an apply changes the
// set, so a count taken before the listing and unchanged after the set read
// shows no apply began in between, and read repeats otherwise. After a few
// repeats read runs once under the read lock, which no apply can interrupt.
//
// This frees the read of the ledger's apply lock only. A store that applies a
// large batch in chunks keeps its own gate until the last chunk, and the read
// starts its store transaction behind that gate.
func (ls *LedgerState) readStableOfApplies(read func() error) error {
	for range 4 {
		applies := ls.utxoSetApplies.Load()
		err := read()
		if ls.utxoSetApplies.Load() == applies {
			return err
		}
	}
	ls.utxoSetApplyMu.RLock()
	defer ls.utxoSetApplyMu.RUnlock()
	return read()
}

// snapshotRowView is one pool's row of snapshotViewLocked's view, read
// without the other rows and without utxoSetApplyMu (see readStableOfApplies).
// The row comes out the same as under the lock.
func (ls *LedgerState) snapshotRowView(
	r EpochStateReader,
	txn ledgerdb.Txn,
	epoch uint64,
	typ string,
	poolKeyHash []byte,
) (*models.PoolStakeSnapshot, error) {
	var out *models.PoolStakeSnapshot
	err := ls.readStableOfApplies(func() error {
		ops := ls.stagedEpochStateOps(txn)
		row, err := r.PoolStakeSnapshot(epoch, typ, poolKeyHash)
		if err != nil {
			return err
		}
		starts, err := stagedRollbackEpochStarts(r, ops)
		if err != nil {
			return err
		}
		view := make(map[string]*models.PoolStakeSnapshot, 1)
		if row != nil {
			view[string(poolKeyHash)] = row
		}
		key := poolKeyHash
		if key == nil {
			// A nil filter keeps every staged pool.
			key = []byte{}
		}
		applyStagedSnapshotOps(view, ops, starts, epoch, typ, key)
		out = view[string(key)]
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// epochStateReader returns the set's epoch state reader and the read mode,
// or false when the set does not serve them.
func (ls *LedgerState) epochStateReader(
	txn ledgerdb.Txn,
) (EpochStateReader, bool) {
	_, mode := ls.utxoSetReader()
	if !mode {
		return nil, false
	}
	r, ok := ls.readSet(txn).(EpochStateReader)
	if !ok {
		return nil, false
	}
	if !ls.epochStateSetLoaded.Load() {
		loaded, err := r.EpochStateLoaded()
		if err != nil || !loaded {
			return nil, false
		}
		ls.epochStateSetLoaded.Store(true)
	}
	return r, mode
}

func (s stagingLedgerDB) GetEpochs(txn ledgerdb.Txn) ([]models.Epoch, error) {
	return s.epochsWhere(txn, nil)
}

// epochsDownReader is the optional EpochStateReader read of the epoch rows from
// one epoch down to the oldest, until fn returns false.
type epochsDownReader interface {
	EpochsDownFrom(epoch uint64, fn func(*models.Epoch) bool) error
}

func (s stagingLedgerDB) GetLatestEpoch(txn ledgerdb.Txn) (*models.Epoch, error) {
	return s.epochWhere(
		txn, math.MaxUint64,
		func(*models.Epoch) (bool, bool) { return true, true },
	)
}

func (s stagingLedgerDB) GetEpochsByEra(
	eraId uint,
	txn ledgerdb.Txn,
) ([]models.Epoch, error) {
	return s.epochsWhere(txn, func(e models.Epoch) bool { return e.EraId == eraId })
}

func (s stagingLedgerDB) epochsWhere(
	txn ledgerdb.Txn,
	keep func(models.Epoch) bool,
) ([]models.Epoch, error) {
	r, mode := s.ls.epochStateReader(txn)
	if !mode || r == nil {
		return nil, s.ls.setFamilyUnserved(nodesettings.FamilyEpochs)
	}
	view, err := s.ls.epochStateView(r, txn)
	return sortedEpochs(view, keep), err
}

func (s stagingLedgerDB) GetEpoch(
	epochId uint64,
	txn ledgerdb.Txn,
) (*models.Epoch, error) {
	return s.epochWhere(txn, epochId, func(e *models.Epoch) (bool, bool) {
		return e.EpochId == epochId, true
	})
}

func (s stagingLedgerDB) GetEpochBySlot(
	slot uint64,
	txn ledgerdb.Txn,
) (*models.Epoch, error) {
	visit := func(e *models.Epoch) (bool, bool) {
		started := e.StartSlot <= slot
		return started && slot < e.StartSlot+uint64(e.LengthInSlots), started
	}
	return s.epochWhere(txn, math.MaxUint64, visit)
}

// epochWhere returns the newest epoch that visit matches, nil when it matches
// none. It visits the rows from the epoch from downwards and stops at a match,
// or where last says that no older row can match: every query looks up an epoch
// or two near the tip, and a chain holds hundreds of rows.
func (s stagingLedgerDB) epochWhere(
	txn ledgerdb.Txn,
	from uint64,
	visit func(*models.Epoch) (match, last bool),
) (*models.Epoch, error) {
	r, mode := s.ls.epochStateReader(txn)
	if !mode || r == nil {
		return nil, s.ls.setFamilyUnserved(nodesettings.FamilyEpochs)
	}
	if down, ok := r.(epochsDownReader); ok {
		if e, ok, err := s.epochDown(down, txn, from, visit); ok || err != nil {
			return e, err
		}
	}
	view, err := s.ls.epochStateView(r, txn)
	if err != nil {
		return nil, err
	}
	var best *models.Epoch
	for _, e := range view {
		if match, _ := visit(&e); match &&
			(best == nil || e.EpochId > best.EpochId) {
			best = &e
		}
	}
	return best, nil
}

// epochDown is epochWhere on the set's rows and the epochs staged over them. ok
// is false when a staged rollback may have removed or changed rows, and the
// caller reads the whole view.
func (s stagingLedgerDB) epochDown(
	r epochsDownReader,
	txn ledgerdb.Txn,
	from uint64,
	visit func(*models.Epoch) (match, last bool),
) (best *models.Epoch, ok bool, err error) {
	s.ls.utxoSetApplyMu.RLock()
	defer s.ls.utxoSetApplyMu.RUnlock()
	staged := make(map[uint64]*models.Epoch)
	for _, o := range s.ls.stagedEpochStateOps(txn) {
		if o.rollbackTo != nil {
			return nil, false, nil
		}
		for _, e := range o.epochs {
			staged[e.EpochId] = &e
		}
	}
	err = r.EpochsDownFrom(from, func(e *models.Epoch) bool {
		if staged[e.EpochId] != nil {
			return true
		}
		match, last := visit(e)
		if match {
			best = e
		}
		return !match && !last
	})
	if err != nil {
		return nil, false, err
	}
	for _, e := range staged {
		if match, _ := visit(e); match &&
			(best == nil || e.EpochId > best.EpochId) {
			best = e
		}
	}
	return best, true, nil
}

func (s stagingLedgerDB) GetPoolStakeSnapshotsByEpoch(
	epoch uint64,
	snapshotType string,
	txn ledgerdb.Txn,
) ([]*models.PoolStakeSnapshot, error) {
	return s.snapshotsWhere(txn, epoch, snapshotType, nil)
}

// GetPoolStakeSnapshotsByEpochBounded returns at most maxRows of the
// snapshot rows of epoch, so a caller that asks for one row more than it
// accepts learns the snapshot is larger without receiving all of it.
func (s stagingLedgerDB) GetPoolStakeSnapshotsByEpochBounded(
	epoch uint64,
	snapshotType string,
	maxRows int,
	txn ledgerdb.Txn,
) ([]*models.PoolStakeSnapshot, error) {
	if maxRows <= 0 {
		return nil, errors.New("pool stake snapshot row limit must be positive")
	}
	r, mode := s.ls.epochStateReader(txn)
	if !mode || r == nil {
		return nil, s.ls.setFamilyUnserved(nodesettings.FamilyEpochs)
	}
	return s.ls.snapshotView(r, txn, epoch, snapshotType, maxRows)
}

func (s stagingLedgerDB) GetPoolStakeSnapshotsForPools(
	epoch uint64,
	snapshotType string,
	poolKeyHashes [][]byte,
	txn ledgerdb.Txn,
) ([]*models.PoolStakeSnapshot, error) {
	want := make(map[string]struct{}, len(poolKeyHashes))
	for _, p := range poolKeyHashes {
		want[string(p)] = struct{}{}
	}
	return s.snapshotsWhere(txn, epoch, snapshotType, func(sn *models.PoolStakeSnapshot) bool {
		_, ok := want[string(sn.PoolKeyHash)]
		return ok
	})
}

func (s stagingLedgerDB) GetPoolStakeSnapshot(
	epoch uint64,
	snapshotType string,
	poolKeyHash []byte,
	txn ledgerdb.Txn,
) (*models.PoolStakeSnapshot, error) {
	r, mode := s.ls.epochStateReader(txn)
	if !mode || r == nil {
		return nil, s.ls.setFamilyUnserved(nodesettings.FamilyEpochs)
	}
	// Header verification reads one pool's row for every header a peer
	// delivers, so this must not cost a read of the whole snapshot, nor wait
	// for a commit's apply to the set.
	return s.ls.snapshotRowView(
		r, txn, epoch, snapshotType, poolKeyHash,
	)
}

func (s stagingLedgerDB) snapshotsWhere(
	txn ledgerdb.Txn,
	epoch uint64,
	typ string,
	keep func(*models.PoolStakeSnapshot) bool,
) ([]*models.PoolStakeSnapshot, error) {
	r, mode := s.ls.epochStateReader(txn)
	if !mode || r == nil {
		return nil, s.ls.setFamilyUnserved(nodesettings.FamilyEpochs)
	}
	all, err := s.ls.snapshotView(r, txn, epoch, typ, 0)
	if err != nil || keep == nil {
		return all, err
	}
	fromSet := make([]*models.PoolStakeSnapshot, 0, len(all))
	for _, sn := range all {
		if keep(sn) {
			fromSet = append(fromSet, sn)
		}
	}
	return fromSet, nil
}
