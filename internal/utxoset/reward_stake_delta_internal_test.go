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

package utxoset

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stakeCred is one credential's input in a generated epoch.
type stakeCred struct {
	pool       byte
	stake      uint64
	owner      bool
	registered bool
}

// stakeWorld is the stake distribution a generated capture history evolves.
type stakeWorld struct {
	rng   *rand.Rand
	creds map[uint32]stakeCred
	next  uint32
}

func newStakeWorld(seed uint64, n int) *stakeWorld {
	w := &stakeWorld{
		rng:   rand.New(rand.NewPCG(seed, seed+1)),
		creds: map[uint32]stakeCred{},
	}
	for range n {
		w.add()
	}
	return w
}

func (w *stakeWorld) add() {
	w.creds[w.next] = stakeCred{
		pool:       byte(w.rng.IntN(5) + 1),
		stake:      w.rng.Uint64N(1_000_000) + 1,
		owner:      w.rng.IntN(20) == 0,
		registered: true,
	}
	w.next++
}

func (w *stakeWorld) pick() uint32 {
	keys := make([]uint32, 0, len(w.creds))
	for k := range w.creds {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys[w.rng.IntN(len(keys))]
}

// step changes a few percent of the credentials the way an epoch does: UTxO
// moves, a reward credit, a delegation move, a deregistration, a pool reap
// (registered off), a new credential.
func (w *stakeWorld) step() {
	n := max(len(w.creds)/50, 2)
	for range n {
		k := w.pick()
		c := w.creds[k]
		c.stake = w.rng.Uint64N(1_000_000) + 1
		w.creds[k] = c
	}
	for range n / 2 {
		k := w.pick()
		c := w.creds[k]
		c.pool = byte(w.rng.IntN(5) + 1)
		w.creds[k] = c
	}
	for range n / 2 {
		k := w.pick()
		c := w.creds[k]
		c.registered = !c.registered
		c.owner = !c.owner
		w.creds[k] = c
	}
	for range n / 2 {
		delete(w.creds, w.pick())
	}
	for range n / 2 {
		w.add()
	}
}

func stakeSlot(epoch uint64) uint64 { return epoch * 1000 }

func stakePoolHash(p byte) []byte { return bytes.Repeat([]byte{p}, 28) }

func (w *stakeWorld) rows(epoch uint64) []*models.RewardStakeInput {
	keys := make([]uint32, 0, len(w.creds))
	for k := range w.creds {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	// A different order every epoch: the set sorts what it is given.
	w.rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	out := make([]*models.RewardStakeInput, 0, len(keys))
	for _, k := range keys {
		c := w.creds[k]
		cred := make([]byte, 28)
		binary.BigEndian.PutUint32(cred, k)
		out = append(out, &models.RewardStakeInput{
			PoolKeyHash:   stakePoolHash(c.pool),
			StakingKey:    cred,
			Epoch:         epoch,
			CredentialTag: uint8(k % 2), //nolint:gosec // 0 or 1
			Stake:         types.Uint64(c.stake),
			Owner:         c.owner,
			Registered:    c.registered,
			CapturedSlot:  stakeSlot(epoch) - 1,
			BoundarySlot:  stakeSlot(epoch),
		})
	}
	return out
}

func cloneStakes(in []*models.RewardStakeInput) []*models.RewardStakeInput {
	out := make([]*models.RewardStakeInput, len(in))
	for i, r := range in {
		cp := *r
		cp.PoolKeyHash = bytes.Clone(r.PoolKeyHash)
		cp.StakingKey = bytes.Clone(r.StakingKey)
		out[i] = &cp
	}
	return out
}

func stakePoint(slot uint64) ocommon.Point {
	h := make([]byte, 32)
	binary.BigEndian.PutUint64(h, slot)
	return ocommon.NewPoint(slot, h)
}

// stakePair is the same history applied to a set that stores every stake row
// and to one that may keep the complete sets as spans.
type stakePair struct {
	t     *testing.T
	full  *Set
	delta *Set
}

func openStakeSet(t *testing.T, dir string) *Set {
	t.Helper()
	set, err := Open(Config{Dir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	return set
}

func newStakePair(t *testing.T) *stakePair {
	t.Helper()
	return &stakePair{
		t:     t,
		full:  openStakeSet(t, t.TempDir()),
		delta: openStakeSet(t, t.TempDir()),
	}
}

// each applies the changes built for one set, at slot, to both. complete says
// whether the set that keeps spans is told the stakes are a complete set.
func (p *stakePair) apply(
	slot uint64,
	build func(complete bool) []ledger.RewardInputChange,
) {
	p.t.Helper()
	for _, c := range []struct {
		set      *Set
		complete bool
	}{{p.full, false}, {p.delta, true}} {
		tip := stakePoint(slot)
		require.NoError(p.t, c.set.ApplyLedgerChanges(
			&tip, ledger.LedgerChanges{RewardInputs: build(c.complete)},
		))
	}
}

// capture is the epoch-boundary write: replace the epoch, save its set.
func (p *stakePair) capture(epoch uint64, rows []*models.RewardStakeInput) {
	p.t.Helper()
	p.apply(stakeSlot(epoch), func(complete bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{
			{Kind: ledger.RewardInputReplace, Epoch: epoch},
			{
				Kind: ledger.RewardInputStakes, Epoch: epoch,
				Stakes: cloneStakes(rows), Complete: complete,
			},
		}
	})
}

func (p *stakePair) prune(epoch uint64, below uint64) {
	p.t.Helper()
	p.apply(stakeSlot(epoch)+500, func(bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{
			{Kind: ledger.RewardInputPrune, PruneBelow: below},
		}
	})
}

func (p *stakePair) rollback(slot uint64) {
	p.t.Helper()
	for _, s := range []*Set{p.full, p.delta} {
		_, err := s.Rollback(stakePoint(slot))
		require.NoError(p.t, err)
	}
}

// same requires every reader of the stake inputs to return the same from both
// sets: each epoch up to last whole, by pool range, as of each slot, and the
// epochs listed.
func (p *stakePair) same(last uint64, label string) {
	p.t.Helper()
	p.sameAt(last, label, true)
}

// sameLive is same without the as-of reads, which walk the journal.
func (p *stakePair) sameLive(last uint64, label string) {
	p.t.Helper()
	p.sameAt(last, label, false)
}

func (p *stakePair) sameAt(last uint64, label string, asOf bool) {
	p.t.Helper()
	// Only the slots around the newest captures and the first are read.
	asOfs := []*uint64{nil}
	for e := uint64(0); asOf && e <= last; e++ {
		if e+2 < last && e > 10 {
			continue
		}
		for _, s := range []uint64{stakeSlot(e) - 1, stakeSlot(e) + 250} {
			asOfs = append(asOfs, &s)
		}
	}
	ranges := [][2][]byte{
		{nil, nil},
		{stakePoolHash(1), stakePoolHash(1)},
		{stakePoolHash(2), stakePoolHash(4)},
		{stakePoolHash(5), stakePoolHash(9)},
		{{0}, stakePoolHash(0)},
	}
	for e := uint64(0); e <= last; e++ {
		if e+4 < last && e > 10 {
			continue
		}
		for _, at := range asOfs {
			for _, r := range ranges {
				want, err := p.full.RewardStakeRows(e, r[0], r[1], at)
				require.NoError(p.t, err)
				got, err := p.delta.RewardStakeRows(e, r[0], r[1], at)
				require.NoError(p.t, err)
				if !assert.ObjectsAreEqual(want, got) {
					at0 := "live"
					if at != nil {
						at0 = fmt.Sprint(*at)
					}
					require.Failf(
						p.t, "stake rows differ",
						"%s: epoch %d as of %s pools %x..%x: %d full rows, "+
							"%d delta rows",
						label, e, at0, r[0], r[1], len(want), len(got),
					)
				}
			}
		}
	}
	wantEpochs, _, err := p.full.RewardInputEpochs()
	require.NoError(p.t, err)
	gotEpochs, _, err := p.delta.RewardInputEpochs()
	require.NoError(p.t, err)
	require.Equal(p.t, wantEpochs, gotEpochs, "%s: epochs listed", label)
}

func countRows(t *testing.T, s *Set, tag byte) int {
	t.Helper()
	n := 0
	require.NoError(t, s.store.Rows([]byte{tag}, func(_, _ []byte) error {
		n++
		return nil
	}))
	return n
}

// Every reader returns the same from a set that keeps the captures as spans
// as from one that keeps every row, across epochs whose credentials mostly do
// not change, and through the prune that trims the window.
func TestStakeSpansReadLikeFullRows(t *testing.T) {
	t.Parallel()
	pair := newStakePair(t)
	w := newStakeWorld(1, 300)
	const first, last = 10, 24
	for e := uint64(first); e <= last; e++ {
		if e > first {
			w.step()
		}
		pair.capture(e, w.rows(e))
		if e >= first+4 {
			pair.prune(e, e-3)
		}
		if e == first+6 || e == last {
			pair.same(e, fmt.Sprintf("capture %d", e))
		} else {
			pair.sameLive(e, fmt.Sprintf("capture %d", e))
		}
	}
	require.Zero(t, countRows(t, pair.delta, badgerutxo.RewardStakeInputTag),
		"the complete sets are held as spans")
	require.Positive(t, countRows(t, pair.delta, badgerutxo.RewardStakeSpanTag))
	// The prune left the marks of the window and the spans that close inside
	// it, and every span that is still open.
	require.Equal(t, 4, countRows(t, pair.delta, badgerutxo.RewardStakeEpochTag))
	closed := 0
	require.NoError(t, pair.delta.store.Rows(
		badgerutxo.RewardStakeClosedPrefix(),
		func(k, _ []byte) error {
			_, lastEpoch, err := badgerutxo.DecodeRewardStakeClosedKey(k)
			require.NoError(t, err)
			require.GreaterOrEqual(t, lastEpoch, uint64(last-3))
			closed++
			return nil
		},
	))
	require.Positive(t, closed)
	spans, open := 0, 0
	require.NoError(t, pair.delta.store.Rows(
		badgerutxo.RewardStakeSpanPrefix(),
		func(k, v []byte) error {
			sp, err := decodeStakeSpan(k, v)
			require.NoError(t, err)
			spans++
			if sp.last == badgerutxo.RewardSpanOpen {
				open++
			}
			return nil
		},
	))
	require.Equal(t, spans-open, closed,
		"every closed span has its index row and every index row its span")
	require.Positive(t, countRows(t, pair.full, badgerutxo.RewardStakeInputTag))
	require.Zero(t, countRows(t, pair.full, badgerutxo.RewardStakeSpanTag))
}

// A capture writes the credentials that changed and nothing per unchanged
// credential: spans and journal entries.
func TestStakeSpanCaptureWritesOnlyChangedCredentials(t *testing.T) {
	t.Parallel()
	set := openStakeSet(t, t.TempDir())
	w := newStakeWorld(2, 1000)
	apply := func(epoch uint64) {
		tip := stakePoint(stakeSlot(epoch))
		require.NoError(t, set.ApplyLedgerChanges(
			&tip, ledger.LedgerChanges{RewardInputs: []ledger.RewardInputChange{
				{Kind: ledger.RewardInputReplace, Epoch: epoch},
				{
					Kind: ledger.RewardInputStakes, Epoch: epoch,
					Stakes: w.rows(epoch), Complete: true,
				},
			}},
		))
	}
	tags := []byte{
		badgerutxo.RewardStakeInputTag, badgerutxo.RewardStakeSpanTag,
		badgerutxo.RewardStakeEpochTag, badgerutxo.RewardStakeClosedTag,
		badgerutxo.StateJournalTag,
	}
	total := func() int {
		n := 0
		for _, tag := range tags {
			n += countRows(t, set, tag)
		}
		return n
	}
	apply(10)
	base := total()
	before := maps.Clone(w.creds)
	w.step()
	apply(11)
	written := total() - base
	changed := 0
	for k, c := range w.creds {
		if o, ok := before[k]; !ok || o != c {
			changed++
		}
	}
	for k := range before {
		if _, ok := w.creds[k]; !ok {
			changed++
		}
	}
	require.Positive(t, changed)
	// At most a closed span, its index entry, a new span and their three
	// journal entries per credential that changed, and the mark with its own.
	require.LessOrEqual(t, written, 6*changed+2,
		"a capture wrote %d entries for %d changed credentials of %d",
		written, changed, len(w.creds))
	require.Less(t, written, len(w.creds)/2,
		"the capture still writes about one entry per credential")
	require.Zero(t, countRows(t, set, badgerutxo.RewardStakeInputTag))
}

// A rollback across several captures restores the stake rows of the epochs
// before them, and the epochs captured again read as the full rows do.
func TestStakeSpansRollBackThroughTheJournal(t *testing.T) {
	t.Parallel()
	pair := newStakePair(t)
	w := newStakeWorld(3, 200)
	pair.apply(5, func(bool) []ledger.RewardInputChange { return nil })
	for e := uint64(10); e <= 22; e++ {
		if e > 10 {
			w.step()
		}
		pair.capture(e, w.rows(e))
	}
	pair.same(22, "before the rollback")

	pair.rollback(stakeSlot(18))
	pair.same(22, "after a rollback to epoch 18's capture")
	for e := uint64(19); e <= 22; e++ {
		got, err := pair.delta.RewardStakeRows(e, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, got, "epoch %d was captured after the target", e)
	}

	w.step()
	for e := uint64(19); e <= 21; e++ {
		w.step()
		pair.capture(e, w.rows(e))
	}
	pair.same(22, "captured again")

	pair.rollback(stakeSlot(11))
	pair.same(22, "after a rollback to epoch 11's capture")
	for e := uint64(12); e <= 21; e++ {
		got, err := pair.delta.RewardStakeRows(e, nil, nil, nil)
		require.NoError(t, err)
		require.Empty(t, got, "epoch %d was captured after the target", e)
	}
	got, err := pair.delta.RewardStakeRows(11, nil, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, got)
	pair.rollback(5)
	pair.same(22, "after a rollback below the first capture")
	require.Zero(t, countRows(t, pair.delta, badgerutxo.RewardStakeSpanTag),
		"the rollback restores no span of a capture it undid")
	require.Zero(t, countRows(t, pair.delta, badgerutxo.RewardStakeClosedTag))
	require.Zero(t, countRows(t, pair.delta, badgerutxo.RewardStakeEpochTag))
}

// Rows an earlier release wrote are read as they are, a capture after them
// starts the spans, and neither the prune nor a rollback to the old epochs
// changes what a reader returns.
func TestStakeSpansOverASetOfFullRows(t *testing.T) {
	t.Parallel()
	deltaDir := t.TempDir()
	full, delta := openStakeSet(t, t.TempDir()), openStakeSet(t, deltaDir)
	w := newStakeWorld(4, 150)
	capture := func(set *Set, epoch uint64, rows []*models.RewardStakeInput, complete bool) {
		tip := stakePoint(stakeSlot(epoch))
		require.NoError(t, set.ApplyLedgerChanges(
			&tip, ledger.LedgerChanges{RewardInputs: []ledger.RewardInputChange{
				{Kind: ledger.RewardInputReplace, Epoch: epoch},
				{
					Kind: ledger.RewardInputStakes, Epoch: epoch,
					Stakes: cloneStakes(rows), Complete: complete,
				},
			}},
		))
	}
	for e := uint64(10); e <= 13; e++ {
		w.step()
		rows := w.rows(e)
		capture(full, e, rows, false)
		capture(delta, e, rows, false)
	}
	require.NoError(t, delta.Close())
	delta, err := Open(Config{Dir: deltaDir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = delta.Close() })
	pair := &stakePair{t: t, full: full, delta: delta}
	pair.same(13, "the old layout reopened")

	// A complete set written over rows the epoch already holds, with no
	// replace before it, is an upsert of full rows, as it is for any epoch
	// of the old layout.
	w.step()
	upsert := w.rows(13)
	pair.apply(stakeSlot(13)+10, func(c bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{{
			Kind: ledger.RewardInputStakes, Epoch: 13,
			Stakes: cloneStakes(upsert), Complete: c,
		}}
	})
	pair.same(13, "a complete set over the rows of an old epoch")
	require.Zero(t, countRows(t, delta, badgerutxo.RewardStakeEpochTag))

	for e := uint64(14); e <= 20; e++ {
		w.step()
		pair.capture(e, w.rows(e))
		pair.sameLive(e, fmt.Sprintf("capture %d over the old rows", e))
	}
	require.Positive(t, countRows(t, delta, badgerutxo.RewardStakeInputTag))
	require.Positive(t, countRows(t, delta, badgerutxo.RewardStakeSpanTag))
	pair.prune(20, 17)
	pair.same(20, "pruned across the old and new rows")
	pair.rollback(stakeSlot(18))
	pair.same(20, "rolled back inside the spans")
}

// A write of rows that are not a complete set to a spanned epoch moves the
// epoch to full rows first, so the rows it overwrites are the ones that
// epoch held, and a rollback of it restores the spans.
func TestStakeSpansConvertToFullRowsForARowWrite(t *testing.T) {
	t.Parallel()
	pair := newStakePair(t)
	w := newStakeWorld(5, 120)
	for e := uint64(10); e <= 14; e++ {
		w.step()
		pair.capture(e, w.rows(e))
	}
	repaired := w.rows(12)[:7]
	for i, r := range repaired {
		r.Stake += 5
		r.Owner = i%2 == 0
	}
	extra := cloneStakes(repaired[:1])[0]
	extra.StakingKey = bytes.Repeat([]byte{0xee}, 28)
	extra.Stake = 77
	repaired = append(repaired, extra)
	pair.apply(stakeSlot(14)+100, func(bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{{
			Kind: ledger.RewardInputStakes, Epoch: 12,
			Stakes: cloneStakes(repaired),
		}}
	})
	pair.same(14, "after a row write to epoch 12")
	require.Positive(t, countRows(t, pair.delta, badgerutxo.RewardStakeInputTag))

	w.step()
	pair.capture(15, w.rows(15))
	pair.same(15, "a capture after the conversion")

	pair.rollback(stakeSlot(14))
	pair.same(15, "after the rollback of the row write")
	pair.rollback(stakeSlot(11))
	pair.same(15, "after a rollback below the converted epoch")
}

// Replacing a spanned epoch empties it, and the next capture starts above it.
func TestStakeSpansReplacedEpochCapturedAgain(t *testing.T) {
	t.Parallel()
	pair := newStakePair(t)
	w := newStakeWorld(6, 120)
	for e := uint64(10); e <= 13; e++ {
		w.step()
		pair.capture(e, w.rows(e))
	}
	pair.apply(stakeSlot(13)+10, func(bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{{
			Kind: ledger.RewardInputReplace, Epoch: 13,
		}}
	})
	pair.same(13, "epoch 13 replaced and not saved")
	got, err := pair.delta.RewardStakeRows(13, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, got)

	w.step()
	pair.apply(stakeSlot(13)+20, func(c bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{{
			Kind: ledger.RewardInputStakes, Epoch: 13,
			Stakes: cloneStakes(w.rows(13)), Complete: c,
		}}
	})
	pair.same(13, "epoch 13 captured again")
	w.step()
	pair.capture(14, w.rows(14))
	w.step()
	pair.capture(15, w.rows(15))
	pair.same(15, "captures after the replaced epoch")
	pair.rollback(stakeSlot(13))
	pair.same(15, "after a rollback to the replaced epoch's first capture")
}

// A rollback between a spanned epoch's capture and the capture that replaces
// it leaves the epoch's rows as the first capture stored them.
func TestStakeSpansReplacementRollsBackToTheReplacedCapture(t *testing.T) {
	t.Parallel()
	pair := newStakePair(t)
	w := newStakeWorld(8, 120)
	poolRow := func(slot uint64, pledge uint64) *models.RewardPoolInput {
		return &models.RewardPoolInput{
			Epoch: 13, PoolKeyHash: stakePoolHash(1), Pledge: types.Uint64(pledge),
			CapturedSlot: slot - 1, BoundarySlot: slot,
		}
	}
	for e := uint64(10); e <= 13; e++ {
		w.step()
		pair.capture(e, w.rows(e))
	}
	pair.apply(stakeSlot(13)+1, func(bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{{
			Kind: ledger.RewardInputPools, Epoch: 13,
			Pools: []*models.RewardPoolInput{poolRow(stakeSlot(13), 5)},
		}}
	})
	first, err := pair.delta.RewardStakeRows(13, nil, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, first)
	firstPools, err := pair.delta.RewardPoolRows(13, nil)
	require.NoError(t, err)
	require.Len(t, firstPools, 1)
	pair.apply(stakeSlot(13)+25, func(bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{
			{Kind: ledger.RewardInputPrune, PruneBelow: 0},
		}
	})
	w.step()
	later := w.rows(13)
	for _, r := range later {
		r.CapturedSlot = stakeSlot(13) + 49
		r.BoundarySlot = stakeSlot(13) + 50
	}
	pair.apply(stakeSlot(13)+50, func(c bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{
			{Kind: ledger.RewardInputReplace, Epoch: 13},
			{
				Kind: ledger.RewardInputPools, Epoch: 13,
				Pools: []*models.RewardPoolInput{poolRow(stakeSlot(13)+50, 9)},
			},
			{
				Kind: ledger.RewardInputStakes, Epoch: 13,
				Stakes: cloneStakes(later), Complete: c,
			},
		}
	})
	pair.same(13, "epoch 13 replaced by a later capture")

	pair.rollback(stakeSlot(13) + 25)
	got, err := pair.delta.RewardStakeRows(13, nil, nil, nil)
	require.NoError(t, err)
	require.Len(t, got, len(first),
		"the rollback restores the rows of the capture it did not undo")
	require.True(t, assert.ObjectsAreEqual(first, got),
		"the rows after the rollback differ from the first capture")
	pools, err := pair.delta.RewardPoolRows(13, nil)
	require.NoError(t, err)
	require.True(t, assert.ObjectsAreEqual(firstPools, pools),
		"the pool rows after the rollback differ from the first capture")
}

// Two captures of one commit, and a capture that follows a rollback in its
// own commit, read as the full rows do.
func TestStakeSpansInOneCommit(t *testing.T) {
	t.Parallel()
	pair := newStakePair(t)
	w := newStakeWorld(7, 100)
	pair.capture(10, w.rows(10))
	w.step()
	rows11 := w.rows(11)
	w.step()
	rows12 := w.rows(12)
	pair.apply(stakeSlot(12), func(c bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{
			{
				Kind: ledger.RewardInputStakes, Epoch: 11,
				Stakes: cloneStakes(rows11), Complete: c,
			},
			{
				Kind: ledger.RewardInputStakes, Epoch: 12,
				Stakes: cloneStakes(rows12), Complete: c,
			},
		}
	})
	pair.same(12, "two captures in one commit")
	w.step()
	pair.capture(13, w.rows(13))
	pair.same(13, "a capture after them")

	// Roll back the capture of epoch 13 and capture it again in the commit
	// that rolls back: the base of the new capture is the set as the rollback
	// leaves it, not the spans the first capture wrote.
	w.step()
	rows13b := w.rows(13)
	for _, s := range []*Set{pair.full, pair.delta} {
		complete := s == pair.delta
		tip := stakePoint(stakeSlot(13) + 7)
		require.NoError(t, s.ApplyLedgerChanges(&tip, ledger.LedgerChanges{
			Utxo: []ledger.UtxoEvent{{
				Point: stakePoint(stakeSlot(12)),
				Cause: ledger.UtxoChangeRollback,
			}},
			RewardInputs: []ledger.RewardInputChange{{
				Kind: ledger.RewardInputStakes, Epoch: 13,
				Stakes: cloneStakes(rows13b), Complete: complete,
			}},
		}))
	}
	pair.same(13, "a capture in the commit of a rollback")
}

// A set larger than one store transaction holds is written as spans across
// several, read back whole, and one rollback drops every chunk.
func TestStakeSpansLargerThanAStoreTransaction(t *testing.T) {
	t.Parallel()
	open := func() *Set {
		set, err := Open(Config{Dir: t.TempDir(), MemTableSize: 16 << 20})
		require.NoError(t, err)
		t.Cleanup(func() { _ = set.Close() })
		return set
	}
	pair := &stakePair{t: t, full: open(), delta: open()}
	const n = 20_000
	w := newStakeWorld(8, n)
	pair.capture(10, w.rows(10))
	w.step()
	pair.capture(11, w.rows(11))
	for _, e := range []uint64{10, 11} {
		want, err := pair.full.RewardStakeRows(e, nil, nil, nil)
		require.NoError(t, err)
		got, err := pair.delta.RewardStakeRows(e, nil, nil, nil)
		require.NoError(t, err)
		require.True(t, assert.ObjectsAreEqual(want, got), "epoch %d", e)
		require.Greater(t, len(got), n/2)
	}
	pair.rollback(stakeSlot(10))
	got, err := pair.delta.RewardStakeRows(11, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, got)
	got, err = pair.delta.RewardStakeRows(10, nil, nil, nil)
	require.NoError(t, err)
	require.Len(t, got, n)
}

// A complete set for an epoch below a span that is still open is written as
// full rows, since the open span does not cover it.
func TestStakeSpansDeclineAnEpochBelowAnOpenSpan(t *testing.T) {
	t.Parallel()
	pair := newStakePair(t)
	w := newStakeWorld(9, 100)
	pair.capture(10, w.rows(10))
	w.step()
	pair.capture(11, w.rows(11))
	pair.prune(11, 12)
	pair.same(11, "both epochs pruned")
	require.Zero(t, countRows(t, pair.delta, badgerutxo.RewardStakeEpochTag))
	require.Positive(t, countRows(t, pair.delta, badgerutxo.RewardStakeSpanTag))

	w.step()
	pair.apply(stakeSlot(11)+700, func(c bool) []ledger.RewardInputChange {
		return []ledger.RewardInputChange{{
			Kind: ledger.RewardInputStakes, Epoch: 10,
			Stakes: cloneStakes(w.rows(10)), Complete: c,
		}}
	})
	pair.same(11, "epoch 10 captured below the open spans")
	require.Zero(t, countRows(t, pair.delta, badgerutxo.RewardStakeEpochTag),
		"epoch 10 is not span-backed")
	require.Equal(t, len(w.rows(10)),
		countRows(t, pair.delta, badgerutxo.RewardStakeInputTag),
		"epoch 10 is stored as full rows")
	got, err := pair.delta.RewardStakeRows(10, nil, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, got)
	w.step()
	pair.capture(12, w.rows(12))
	pair.same(12, "a capture after it")
}

// A reload of the reward inputs from the metadata store drops the spans, the
// marks and the closed span index with the full rows.
func TestLoadRewardInputsDropsStakeSpans(t *testing.T) {
	t.Parallel()
	pair := newStakePair(t)
	w := newStakeWorld(10, 100)
	pair.capture(10, w.rows(10))
	w.step()
	pair.capture(11, w.rows(11))
	for _, tag := range []byte{
		badgerutxo.RewardStakeSpanTag, badgerutxo.RewardStakeEpochTag,
		badgerutxo.RewardStakeClosedTag,
	} {
		require.Positive(t, countRows(t, pair.delta, tag))
	}
	kept, err := pair.delta.store.SpanIndexKept()
	require.NoError(t, err)
	require.True(t, kept)
	require.NoError(t, pair.delta.store.LoadRewardInputs(
		func(func(k, v []byte) error, func(uint64, []byte) error) error {
			return nil
		},
	))
	kept, err = pair.delta.store.SpanIndexKept()
	require.NoError(t, err)
	require.False(t, kept, "the open span index it dropped is not kept")
	for _, tag := range []byte{
		badgerutxo.RewardStakeSpanTag, badgerutxo.RewardStakeEpochTag,
		badgerutxo.RewardStakeClosedTag,
	} {
		require.Zero(t, countRows(t, pair.delta, tag), "tag %c", tag)
	}
	got, err := pair.delta.RewardStakeRows(11, nil, nil, nil)
	require.NoError(t, err)
	require.Empty(t, got)
}

// stepPercent changes about percent of the credentials: stake moves, delegation
// moves, removals and new credentials.
func (w *stakeWorld) stepPercent(percent int) {
	n := max(len(w.creds)*percent/100, 4)
	for range n / 2 {
		k := w.pick()
		c := w.creds[k]
		c.stake = w.rng.Uint64N(1_000_000) + 1
		w.creds[k] = c
	}
	for range n / 4 {
		k := w.pick()
		c := w.creds[k]
		c.pool = byte(w.rng.IntN(5) + 1)
		w.creds[k] = c
	}
	for range n / 8 {
		delete(w.creds, w.pick())
	}
	for range n / 8 {
		w.add()
	}
}

// BenchmarkStakeCapture measures one epoch-boundary capture, the replace and
// the save, of a set where 1% of the credentials change, as full rows and as
// spans. entries/op counts the rows the capture added to the set, journal
// entries included.
func BenchmarkStakeCapture(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		for _, spans := range []bool{false, true} {
			name := fmt.Sprintf("%dk/full", n/1000)
			if spans {
				name = fmt.Sprintf("%dk/spans", n/1000)
			}
			b.Run(name, func(b *testing.B) {
				set, err := Open(Config{Dir: b.TempDir()})
				require.NoError(b, err)
				b.Cleanup(func() { _ = set.Close() })
				w := newStakeWorld(11, n)
				apply := func(epoch uint64, rows []*models.RewardStakeInput) {
					tip := stakePoint(stakeSlot(epoch))
					require.NoError(b, set.ApplyLedgerChanges(
						&tip, ledger.LedgerChanges{
							RewardInputs: []ledger.RewardInputChange{
								{Kind: ledger.RewardInputReplace, Epoch: epoch},
								{
									Kind: ledger.RewardInputStakes, Epoch: epoch,
									Stakes: rows, Complete: spans,
								},
							},
						},
					))
				}
				total := func() int {
					c := 0
					for _, tag := range []byte{
						badgerutxo.RewardStakeInputTag,
						badgerutxo.RewardStakeSpanTag,
						badgerutxo.RewardStakeEpochTag,
						badgerutxo.RewardStakeClosedTag,
						badgerutxo.StateJournalTag,
					} {
						_ = set.store.Keys([]byte{tag}, func([]byte) error {
							c++
							return nil
						})
					}
					return c
				}
				epoch := uint64(10)
				apply(epoch, w.rows(epoch))
				var entries int
				b.ResetTimer()
				for range b.N {
					b.StopTimer()
					epoch++
					w.stepPercent(1)
					rows := w.rows(epoch)
					before := total()
					b.StartTimer()
					apply(epoch, rows)
					b.StopTimer()
					entries += total() - before
					tip := stakePoint(stakeSlot(epoch) + 500)
					require.NoError(b, set.ApplyLedgerChanges(
						&tip, ledger.LedgerChanges{
							RewardInputs: []ledger.RewardInputChange{{
								Kind: ledger.RewardInputPrune, PruneBelow: epoch - 3,
							}},
						},
					))
					b.StartTimer()
				}
				b.ReportMetric(float64(entries)/float64(b.N), "entries/op")
			})
		}
	}
}

// A credential that moves to a pool sorting before its old one keeps an
// open-span index row naming its new span.
func TestStakeSpansIndexSurvivesMoveToLowerPool(t *testing.T) {
	t.Parallel()
	set := openStakeSet(t, t.TempDir())
	w := newStakeWorld(3, 4)
	cred := uint32(0)
	apply := func(epoch uint64) {
		tip := stakePoint(stakeSlot(epoch))
		require.NoError(t, set.ApplyLedgerChanges(
			&tip, ledger.LedgerChanges{RewardInputs: []ledger.RewardInputChange{
				{Kind: ledger.RewardInputReplace, Epoch: epoch},
				{
					Kind: ledger.RewardInputStakes, Epoch: epoch,
					Stakes: w.rows(epoch), Complete: true,
				},
			}},
		))
	}
	c := w.creds[cred]
	c.pool = 9
	w.creds[cred] = c
	apply(10)
	c.pool = 2
	w.creds[cred] = c
	apply(11)

	key := make([]byte, 28)
	binary.BigEndian.PutUint32(key, cred)
	idx, ok, err := set.store.Row(badgerutxo.OpenSpanKey(uint8(cred%2), key)) //nolint:gosec // 0 or 1
	require.NoError(t, err)
	require.True(t, ok, "the open span of the credential has no index row")
	pool, first, err := badgerutxo.DecodeOpenSpan(idx)
	require.NoError(t, err)
	require.Equal(t, stakePoolHash(2), pool)
	require.Equal(t, uint64(11), first)
}
