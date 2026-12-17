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
	"slices"
	"sort"
	"sync"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
)

// rewardAfterIndex holds the staged account outputs of one epoch that follow
// the last page a transaction read, in accountOutputLess order, so that the
// pages of one recheck visit each staged output a bounded number of times:
// the changes a transaction stages between pages (the recheck's own
// corrections) are read once when they arrive, and the outputs a page has
// passed are dropped. It lives on the transaction's staging batch and is
// rebuilt whenever the staged batches are not the ones it has read followed
// by appended changes, or a page does not follow the last.
type rewardAfterIndex struct {
	mu sync.Mutex

	built   bool
	epoch   uint64
	cleared bool
	ceiling *uint64
	// after is the key of the last page read; every staged output is past it.
	after *models.RewardAccountOutput
	marks []rewardAfterMark
	// staged is sorted, holds one output per key, the latest staged.
	staged []*models.RewardAccountOutput
}

// rewardAfterMark is what the index has read of one staged batch.
type rewardAfterMark struct {
	batch      *utxoSetBatch
	derived    int
	rollbackTo *uint64
}

func rewardAfterMarksOf(
	batches []*utxoSetBatch,
	ops []epochStateOps,
) []rewardAfterMark {
	marks := make([]rewardAfterMark, len(batches))
	for i, b := range batches {
		marks[i] = rewardAfterMark{
			batch:      b,
			derived:    len(ops[i].rewardDerived),
			rollbackTo: ops[i].rollbackTo,
		}
	}
	return marks
}

func sameRollbackTo(a, b *uint64) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

// rewardAfterKey is the keyset position of o, detached from the page row the
// caller goes on to change.
func rewardAfterKey(o *models.RewardAccountOutput) *models.RewardAccountOutput {
	if o == nil {
		return nil
	}
	return &models.RewardAccountOutput{
		CredentialTag: o.CredentialTag,
		StakingKey:    bytes.Clone(o.StakingKey),
		PoolKeyHash:   bytes.Clone(o.PoolKeyHash),
		RewardType:    o.RewardType,
	}
}

// appendsOnly reports whether ops are the batches the index has read with
// changes appended that neither clear the epoch nor move a rollback, and the
// page follows the last one.
func (x *rewardAfterIndex) appendsOnly(
	epoch uint64,
	after *models.RewardAccountOutput,
	batches []*utxoSetBatch,
	ops []epochStateOps,
) bool {
	if !x.built || x.epoch != epoch || len(x.marks) != len(batches) {
		return false
	}
	if x.after != nil &&
		(after == nil || accountOutputLess(after, x.after) < 0) {
		return false
	}
	for i, m := range x.marks {
		if m.batch != batches[i] ||
			len(ops[i].rewardDerived) < m.derived ||
			!sameRollbackTo(m.rollbackTo, ops[i].rollbackTo) {
			return false
		}
		tail := ops[i].rewardDerived[m.derived:]
		// Only the last batch's changes follow every other's in staging
		// order, as the tail merged over the index must.
		if len(tail) > 0 && i != len(x.marks)-1 {
			return false
		}
		for _, c := range tail {
			if c.Kind == RewardDerivedReplace || c.Kind == RewardDerivedPrune {
				return false
			}
		}
	}
	return true
}

// stagedAccountsOf appends to rows the outputs of epoch that follow after in
// change.
func stagedAccountsOf(
	rows []*models.RewardAccountOutput,
	c RewardDerivedChange,
	epoch uint64,
	after *models.RewardAccountOutput,
) []*models.RewardAccountOutput {
	if c.Kind != RewardDerivedAccounts {
		return rows
	}
	for _, a := range c.Accounts {
		if a.Epoch != epoch ||
			(after != nil && accountOutputLess(a, after) <= 0) {
			continue
		}
		rows = append(rows, a)
	}
	return rows
}

// mergeStaged returns the sorted outputs of staged and added, one per key,
// the later of added winning, and of an equal key in staged the added.
func mergeStaged(
	staged, added []*models.RewardAccountOutput,
) []*models.RewardAccountOutput {
	if len(added) == 0 {
		if staged == nil {
			return []*models.RewardAccountOutput{}
		}
		return staged
	}
	slices.SortStableFunc(added, accountOutputLess)
	uniq := make([]*models.RewardAccountOutput, 0, len(added))
	for _, a := range added {
		if n := len(uniq); n > 0 && accountOutputLess(uniq[n-1], a) == 0 {
			uniq[n-1] = a
			continue
		}
		uniq = append(uniq, a)
	}
	out := make([]*models.RewardAccountOutput, 0, len(staged)+len(uniq))
	i, j := 0, 0
	for i < len(staged) && j < len(uniq) {
		switch c := accountOutputLess(staged[i], uniq[j]); {
		case c < 0:
			out = append(out, staged[i])
			i++
		case c > 0:
			out = append(out, uniq[j])
			j++
		default:
			out = append(out, uniq[j])
			i++
			j++
		}
	}
	for ; i < len(staged); i++ {
		out = append(out, staged[i])
	}
	for ; j < len(uniq); j++ {
		out = append(out, uniq[j])
	}
	return out
}

// advance brings the index to the staged batches and the page that follows
// after. It returns whether the staged changes cleared the epoch's committed
// rows and the rollback ceiling the committed rows are read at.
func (x *rewardAfterIndex) advance(
	epoch uint64,
	after *models.RewardAccountOutput,
	batches []*utxoSetBatch,
	ops []epochStateOps,
) (bool, *uint64) {
	if x.appendsOnly(epoch, after, batches, ops) {
		var added []*models.RewardAccountOutput
		for i, m := range x.marks {
			for _, c := range ops[i].rewardDerived[m.derived:] {
				added = stagedAccountsOf(added, c, epoch, after)
			}
		}
		x.staged = mergeStaged(x.staged, added)
	} else {
		st := rewardDerivedStagedOf(ops)
		cleared, changes := rewardDerivedView{st: st}.cleared(epoch)
		var added []*models.RewardAccountOutput
		for _, c := range changes {
			added = stagedAccountsOf(added, c, epoch, after)
		}
		x.built, x.epoch = true, epoch
		x.cleared, x.ceiling = cleared, st.ceiling
		x.staged = mergeStaged([]*models.RewardAccountOutput{}, added)
	}
	x.marks = rewardAfterMarksOf(batches, ops)
	if after != nil {
		passed := sort.Search(len(x.staged), func(i int) bool {
			return accountOutputLess(x.staged[i], after) > 0
		})
		if passed > 0 {
			x.staged = x.staged[passed:]
		}
	}
	x.after = rewardAfterKey(after)
	return x.cleared, x.ceiling
}

// merge returns the page: the committed rows got with the staged outputs up
// to the last of them, or every staged output when got is short of limit.
// A staged output replaces the committed one under its key.
func (x *rewardAfterIndex) merge(
	got []*models.RewardAccountOutput,
	limit int,
) []*models.RewardAccountOutput {
	staged := x.staged
	end := len(staged)
	if len(got) >= limit {
		bound := got[len(got)-1]
		end = sort.Search(len(staged), func(i int) bool {
			return accountOutputLess(staged[i], bound) > 0
		})
	}
	out := make([]*models.RewardAccountOutput, 0, len(got)+end)
	i, j := 0, 0
	take := func(a *models.RewardAccountOutput) {
		cp := cloneRewardOutput(a)
		out = append(out, &cp)
	}
	for i < len(got) && j < end {
		switch c := accountOutputLess(got[i], staged[j]); {
		case c < 0:
			out = append(out, got[i])
			i++
		case c > 0:
			take(staged[j])
			j++
		default:
			take(staged[j])
			i++
			j++
		}
	}
	for ; i < len(got); i++ {
		out = append(out, got[i])
	}
	for ; j < end; j++ {
		take(staged[j])
	}
	return out
}

// reset drops what the index holds once a recheck's paging has ended.
func (x *rewardAfterIndex) reset() {
	x.built, x.marks, x.staged, x.after, x.ceiling = false, nil, nil, nil, nil
}

// rewardAccountsAfter is rewardDerivedView.accountsAfter for the pages of one
// recheck: the transaction's staged outputs are indexed once and read from
// the index, where the view would scan every staged output again on each page.
// A transaction that has staged nothing has no batch to keep the index on and
// reads through the view.
func (ls *LedgerState) rewardAccountsAfter(
	r RewardDerivedReader,
	txn ledgerdb.Txn,
	epoch uint64,
	after *models.RewardAccountOutput,
	limit int,
) ([]*models.RewardAccountOutput, error) {
	x, cleared, ceiling, v := ls.rewardAfterIndexAt(r, txn, epoch, after)
	if x == nil {
		return v.accountsAfter(epoch, after, limit)
	}
	defer x.mu.Unlock()
	var got []*models.RewardAccountOutput
	if !cleared {
		var err error
		got, err = r.RewardAccountOutputRowsAfter(epoch, after, limit, ceiling)
		if err != nil {
			return nil, err
		}
	}
	out := x.merge(got, limit)
	if len(out) == 0 {
		x.reset()
	}
	return out, nil
}

// rewardAfterIndexAt returns txn's index advanced to the page after, locked,
// or the view to read through when txn has staged nothing.
func (ls *LedgerState) rewardAfterIndexAt(
	r RewardDerivedReader,
	txn ledgerdb.Txn,
	epoch uint64,
	after *models.RewardAccountOutput,
) (*rewardAfterIndex, bool, *uint64, rewardDerivedView) {
	ls.utxoSetApplyMu.RLock()
	defer ls.utxoSetApplyMu.RUnlock()
	batches := ls.stagedBatchesSeenBy(txn)
	ls.utxoSetMu.Lock()
	ops := make([]epochStateOps, len(batches))
	for i, b := range batches {
		ops[i] = epochStateOpsOf(b)
	}
	var x *rewardAfterIndex
	if txn != nil {
		if own := ls.utxoSetBatches[txn]; own != nil {
			if own.rewardAfter == nil {
				own.rewardAfter = &rewardAfterIndex{}
			}
			x = own.rewardAfter
		}
	}
	ls.utxoSetMu.Unlock()
	if x == nil {
		st := rewardDerivedStagedOf(ops)
		return nil, false, nil, rewardDerivedView{r: r, at: st.ceiling, st: st}
	}
	x.mu.Lock()
	cleared, ceiling := x.advance(epoch, after, batches, ops)
	return x, cleared, ceiling, rewardDerivedView{}
}
