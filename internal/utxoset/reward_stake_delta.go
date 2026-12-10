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
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger"
)

// An epoch's stake inputs are either full rows (the I family) or, when the
// epoch has a live mark, the spans that cover it. A capture of the complete
// set stores only the credentials that changed since the epoch before:
// invariants the readers and the writers keep are
//
//   - the stake rows of a marked epoch are exactly the spans with
//     first <= epoch <= last, and a marked epoch has no I rows;
//   - at most one open span exists per credential, and no open span starts
//     after the newest mark, so an open span covers every later marked epoch
//     until a capture closes it;
//   - a mark is voided, never removed, when its epoch's rows move to the I
//     family, so a later capture still starts above it.
//
// Every put and delete is journaled at the capture's slot except the prune's,
// so a rollback restores the spans, marks and index rows a capture changed.
const (
	stakeSpanValueLen = 8 + 8 + 1
	stakeMarkValueLen = 1 + 8 + 8 + 8
)

type stakeMark struct {
	live               bool
	captured, boundary uint64
	rows               uint64
}

func (m stakeMark) slot() uint64 {
	return ledger.RewardInputSlot(m.captured, m.boundary)
}

func encodeStakeMark(m stakeMark) []byte {
	v := make([]byte, 0, stakeMarkValueLen)
	v = append(v, flag(m.live, 1))
	v = appendU64(v, m.captured)
	v = appendU64(v, m.boundary)
	return appendU64(v, m.rows)
}

func decodeStakeMark(v []byte) (stakeMark, error) {
	if len(v) != stakeMarkValueLen {
		return stakeMark{}, errRewardInputRow
	}
	return stakeMark{
		live:     v[0]&1 != 0,
		captured: binary.BigEndian.Uint64(v[1:]),
		boundary: binary.BigEndian.Uint64(v[9:]),
		rows:     binary.BigEndian.Uint64(v[17:]),
	}, nil
}

func encodeStakeSpan(last uint64, in *models.RewardStakeInput) []byte {
	v := make([]byte, 0, stakeSpanValueLen)
	v = appendU64(v, last)
	v = appendU64(v, uint64(in.Stake))
	return append(
		v, flag(in.Owner, stakeOwner)|flag(in.Registered, stakeRegistered),
	)
}

// stakeSpan is a decoded span row.
type stakeSpan struct {
	pool, cred  []byte
	tag         uint8
	first, last uint64
	stake       uint64
	flags       byte
}

func decodeStakeSpan(k, v []byte) (stakeSpan, error) {
	pool, tag, cred, first, err := badgerutxo.DecodeRewardStakeSpanKey(k)
	if err != nil {
		return stakeSpan{}, err
	}
	if len(v) != stakeSpanValueLen {
		return stakeSpan{}, errRewardInputRow
	}
	return stakeSpan{
		pool: pool, tag: tag, cred: cred, first: first,
		last:  binary.BigEndian.Uint64(v),
		stake: binary.BigEndian.Uint64(v[8:]),
		flags: v[16],
	}, nil
}

func (sp stakeSpan) covers(epoch uint64) bool {
	return sp.first <= epoch && epoch <= sp.last
}

func (sp stakeSpan) input(epoch uint64, m stakeMark) *models.RewardStakeInput {
	return &models.RewardStakeInput{
		PoolKeyHash:   slices.Clone(sp.pool),
		StakingKey:    slices.Clone(sp.cred),
		Epoch:         epoch,
		CredentialTag: sp.tag,
		Stake:         types.Uint64(sp.stake),
		Owner:         sp.flags&stakeOwner != 0,
		Registered:    sp.flags&stakeRegistered != 0,
		CapturedSlot:  m.captured,
		BoundarySlot:  m.boundary,
	}
}

func stakeInputLess(a, b *models.RewardStakeInput) int {
	return cmp.Or(
		bytes.Compare(a.PoolKeyHash, b.PoolKeyHash),
		cmp.Compare(a.CredentialTag, b.CredentialTag),
		bytes.Compare(a.StakingKey, b.StakingKey),
	)
}

func compareSpanToInput(sp stakeSpan, in *models.RewardStakeInput) int {
	return cmp.Or(
		bytes.Compare(sp.pool, in.PoolKeyHash),
		cmp.Compare(sp.tag, in.CredentialTag),
		bytes.Compare(sp.cred, in.StakingKey),
	)
}

// closedSpan is a span a commit closed, which a later prune of the same
// commit must still find: the index row is not in the store yet.
type closedSpan struct {
	last          uint64
	span, indexed []byte
}

// rowsRange reads the rows of prefix from up to, not including, to, as the
// store holds them after the rollback the commit carries, if any.
func (b *rewardInputRows) rowsRange(
	prefix, from, to []byte,
	fn func(k, v []byte) error,
) error {
	if b.asOf == nil {
		return b.s.store.RowsBetween(prefix, from, to, fn)
	}
	return b.s.store.RowsAtBetween(prefix, from, to, *b.asOf, fn)
}

// loadMarks reads every mark once. A mark exists for as long as its epoch is
// inside the retention window, so there are a handful.
func (b *rewardInputRows) loadMarks() error {
	if b.marks != nil {
		return nil
	}
	marks := map[uint64]*stakeMark{}
	err := b.rowsRange(
		badgerutxo.RewardStakeEpochMarkPrefix(), nil, nil,
		func(k, v []byte) error {
			epoch, err := badgerutxo.DecodeRewardStakeEpochKey(k)
			if err != nil {
				return err
			}
			m, err := decodeStakeMark(v)
			if err != nil {
				return err
			}
			marks[epoch] = &m
			return nil
		},
	)
	if err != nil {
		return err
	}
	b.marks = marks
	return nil
}

// putMark writes the mark of epoch, journaled at slot.
func (b *rewardInputRows) putMark(epoch, slot uint64, m stakeMark) {
	b.rows = append(b.rows, badgerutxo.RowPut{
		Slot:  slot,
		Key:   badgerutxo.RewardStakeEpochKey(epoch),
		Value: encodeStakeMark(m),
	})
	b.marks[epoch] = &m
}

// voidDelta turns the mark of epoch into a void one when it is live, because
// the rows of the epoch are replaced or moved to the I family. The void is
// journaled at the later of slot and the mark's own slot, so a rollback that
// undoes the replacement also makes the spans the epoch's rows again.
func (b *rewardInputRows) voidDelta(epoch, slot uint64) error {
	if err := b.loadMarks(); err != nil {
		return err
	}
	m := b.marks[epoch]
	if m == nil || !m.live {
		return nil
	}
	void := *m
	void.live = false
	b.putMark(epoch, max(slot, m.slot()), void)
	return nil
}

// convertDelta moves the stake rows of epoch from spans to the I family, so a
// full-row write to the epoch finds the rows it overwrites.
func (b *rewardInputRows) convertDelta(epoch uint64) error {
	if err := b.loadMarks(); err != nil {
		return err
	}
	m := b.marks[epoch]
	if m == nil || !m.live {
		return nil
	}
	rows, err := b.s.readStakeSpans(epoch, *m, nil, nil, b.asOf)
	if err != nil {
		return err
	}
	b.rows = append(b.rows, badgerutxo.RowPut{
		Slot:            m.slot(),
		Key:             badgerutxo.RewardStakeInputEpochPrefix(epoch),
		TombstonePrefix: true,
	})
	b.bulk[epoch] = true
	delete(b.wiped, epoch)
	for _, in := range rows {
		k, err := badgerutxo.RewardStakeInputKey(
			epoch, in.PoolKeyHash, in.CredentialTag, in.StakingKey,
		)
		if err != nil {
			return err
		}
		b.rows = append(b.rows, badgerutxo.RowPut{
			Slot: m.slot(), Key: k, Value: encodeRewardStake(in),
			SkipJournal: true,
		})
	}
	return b.voidDelta(epoch, 0)
}

// stakeSet stores the complete stake set of c.Epoch as spans when it can, and
// reports whether it did. It declines, leaving the full-row path to write the
// epoch, whenever the epoch is not the newest the layout holds, already has
// rows, mixes slots or credentials, or the commit cannot be read against the
// committed spans: a rollback ahead of the change, or another capture before
// it.
func (b *rewardInputRows) stakeSet(c ledger.RewardInputChange) (bool, error) {
	if b.spanStaged || b.asOf != nil || len(c.Stakes) == 0 {
		return false, nil
	}
	epoch := c.Epoch
	first := c.Stakes[0]
	for _, in := range c.Stakes {
		if in.Epoch != epoch || in.CapturedSlot != first.CapturedSlot ||
			in.BoundarySlot != first.BoundarySlot ||
			len(in.PoolKeyHash) != badgerutxo.RewardHashLen ||
			len(in.StakingKey) != badgerutxo.RewardHashLen {
			return false, nil
		}
	}
	if err := b.loadMarks(); err != nil {
		return false, err
	}
	for e := range b.marks {
		if e >= epoch {
			return false, nil
		}
	}
	has, err := b.hasStakeRows(epoch)
	if err != nil || has {
		return false, err
	}
	byKey := slices.Clone(c.Stakes)
	slices.SortFunc(byKey, stakeInputLess)
	byCred := slices.Clone(c.Stakes)
	slices.SortFunc(byCred, func(a, b *models.RewardStakeInput) int {
		return cmp.Or(
			cmp.Compare(a.CredentialTag, b.CredentialTag),
			bytes.Compare(a.StakingKey, b.StakingKey),
		)
	})
	for i := 1; i < len(byCred); i++ {
		if byCred[i-1].CredentialTag == byCred[i].CredentialTag &&
			bytes.Equal(byCred[i-1].StakingKey, byCred[i].StakingKey) {
			return false, nil
		}
	}
	plan, closed, ok, err := b.planSpans(epoch, byKey)
	if err != nil || !ok {
		return false, err
	}
	b.rows = append(b.rows, plan...)
	b.closed = append(b.closed, closed...)
	mark := stakeMark{
		live: true, captured: first.CapturedSlot,
		boundary: first.BoundarySlot, rows: uint64(len(byKey)),
	}
	b.putMark(epoch, mark.slot(), mark)
	b.spanStaged = true
	return true, nil
}

// spanPlan collects the puts that move the open spans to the spans of epoch.
// Opening a span also writes its credential's open-span index row, and closing
// or deleting one removes it.
type spanPlan struct {
	epoch  uint64
	slot   uint64
	out    []badgerutxo.RowPut
	closed []closedSpan
}

func (p *spanPlan) open(in *models.RewardStakeInput) error {
	k, err := badgerutxo.RewardStakeSpanKey(
		in.PoolKeyHash, in.CredentialTag, in.StakingKey, p.epoch,
	)
	if err != nil {
		return err
	}
	p.out = append(p.out,
		badgerutxo.RowPut{
			Slot: p.slot, Key: k,
			Value: encodeStakeSpan(badgerutxo.RewardSpanOpen, in),
		},
		badgerutxo.RowPut{
			Slot: p.slot,
			Key:  badgerutxo.OpenSpanKey(in.CredentialTag, in.StakingKey),
			Value: badgerutxo.EncodeOpenSpan(
				in.PoolKeyHash, p.epoch,
			),
		},
	)
	return nil
}

// puts returns the planned puts. A credential that moves to a pool sorting
// before its old one has its new span opened before the old one is closed, so
// the close's delete of the open-span index row must not follow the open's put
// of it.
func (p *spanPlan) puts() []badgerutxo.RowPut {
	written := make(map[string]struct{})
	for _, r := range p.out {
		if !r.Delete && len(r.Key) > 0 && r.Key[0] == badgerutxo.OpenSpanTag {
			written[string(r.Key)] = struct{}{}
		}
	}
	out := p.out[:0]
	for _, r := range p.out {
		if r.Delete && len(r.Key) > 0 && r.Key[0] == badgerutxo.OpenSpanTag {
			if _, ok := written[string(r.Key)]; ok {
				continue
			}
		}
		out = append(out, r)
	}
	return out
}

func (p *spanPlan) closeSpan(k []byte, sp stakeSpan) {
	p.out = append(p.out, badgerutxo.RowPut{
		Slot: p.slot, Key: badgerutxo.OpenSpanKey(sp.tag, sp.cred),
		Delete: true,
	})
	if sp.first >= p.epoch {
		// A span of this epoch itself has no earlier epoch to close at.
		p.out = append(p.out, badgerutxo.RowPut{
			Slot: p.slot, Key: slices.Clone(k), Delete: true,
		})
		return
	}
	v := encodeStakeSpan(p.epoch-1, &models.RewardStakeInput{
		Stake:      types.Uint64(sp.stake),
		Owner:      sp.flags&stakeOwner != 0,
		Registered: sp.flags&stakeRegistered != 0,
	})
	idx := badgerutxo.RewardStakeClosedKey(p.epoch-1, k)
	p.out = append(p.out,
		badgerutxo.RowPut{Slot: p.slot, Key: slices.Clone(k), Value: v},
		badgerutxo.RowPut{Slot: p.slot, Key: idx, Value: []byte{}},
	)
	p.closed = append(p.closed, closedSpan{
		last: p.epoch - 1, span: slices.Clone(k), indexed: idx,
	})
}

// planSpans lists the puts that turn the open spans into the spans of epoch's
// set, byKey ordered by pool, credential tag and credential. It reports false
// when an open span starts after epoch.
func (b *rewardInputRows) planSpans(
	epoch uint64,
	byKey []*models.RewardStakeInput,
) ([]badgerutxo.RowPut, []closedSpan, bool, error) {
	plan := &spanPlan{
		epoch: epoch,
		slot: ledger.RewardInputSlot(
			byKey[0].CapturedSlot, byKey[0].BoundarySlot,
		),
	}
	var next int
	var bad bool
	err := b.s.store.Rows(
		badgerutxo.RewardStakeSpanPrefix(),
		func(k, v []byte) error {
			sp, err := decodeStakeSpan(k, v)
			if err != nil {
				return err
			}
			if sp.last != badgerutxo.RewardSpanOpen {
				return nil
			}
			if sp.first > epoch {
				bad = true
				return errStop
			}
			for next < len(byKey) && compareSpanToInput(sp, byKey[next]) > 0 {
				if err := plan.open(byKey[next]); err != nil {
					return err
				}
				next++
			}
			if next < len(byKey) && compareSpanToInput(sp, byKey[next]) == 0 {
				in := byKey[next]
				next++
				if sp.stake == uint64(in.Stake) &&
					sp.flags == flag(in.Owner, stakeOwner)|
						flag(in.Registered, stakeRegistered) {
					return nil
				}
				plan.closeSpan(k, sp)
				return plan.open(in)
			}
			plan.closeSpan(k, sp)
			return nil
		},
	)
	if bad {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	for ; next < len(byKey); next++ {
		if err := plan.open(byKey[next]); err != nil {
			return nil, nil, false, err
		}
	}
	return plan.puts(), plan.closed, true, nil
}

// stakeDelta stores the stake set of c.Epoch as the spans of the set of
// c.BaseEpoch with the credentials among c.Candidates set to their rows in
// c.Stakes, or closed when they have none, and the spans of c.ExcludedPools
// closed. It reads the candidates' open spans through the open-span index and
// never scans the others. The capture that staged it checked the base, so a
// change that does not apply to it is an error, not a fallback.
func (b *rewardInputRows) stakeDelta(c ledger.RewardInputChange) error {
	epoch := c.Epoch
	if b.spanStaged || b.asOf != nil {
		return fmt.Errorf(
			"utxoset: stake delta of epoch %d over a commit that changed the spans or rolled back",
			epoch,
		)
	}
	if err := b.loadMarks(); err != nil {
		return err
	}
	base := b.marks[c.BaseEpoch]
	if base == nil || !base.live {
		return fmt.Errorf(
			"utxoset: stake delta of epoch %d has no live base at epoch %d",
			epoch, c.BaseEpoch,
		)
	}
	for e := range b.marks {
		if e > c.BaseEpoch {
			return fmt.Errorf(
				"utxoset: stake delta of epoch %d is not over the newest mark %d",
				epoch, e,
			)
		}
	}
	if c.BaseEpoch >= epoch {
		return fmt.Errorf(
			"utxoset: stake delta of epoch %d over epoch %d", epoch, c.BaseEpoch,
		)
	}
	has, err := b.hasStakeRows(epoch)
	if err != nil {
		return err
	}
	if has {
		return fmt.Errorf("utxoset: epoch %d already has stake rows", epoch)
	}
	plan := &spanPlan{
		epoch: epoch, slot: ledger.RewardInputSlot(c.CapturedSlot, c.BoundarySlot),
	}
	inputs := make(map[string]*models.RewardStakeInput, len(c.Stakes))
	for _, in := range c.Stakes {
		if len(in.PoolKeyHash) != badgerutxo.RewardHashLen ||
			len(in.StakingKey) != badgerutxo.RewardHashLen {
			return fmt.Errorf(
				"utxoset: stake input of %d:%x has a malformed pool or credential",
				in.CredentialTag, in.StakingKey,
			)
		}
		ref := models.NewStakeCredentialRef(in.CredentialTag, in.StakingKey)
		inputs[ref.MapKey()] = in
	}
	rows := int64(base.rows) //nolint:gosec // a row count
	handled := make(map[string]struct{}, len(c.Candidates))
	for _, ref := range c.Candidates {
		if len(ref.Key) != badgerutxo.RewardHashLen {
			continue
		}
		if _, ok := handled[ref.MapKey()]; ok {
			continue
		}
		handled[ref.MapKey()] = struct{}{}
		sp, k, found, err := b.openSpan(ref)
		if err != nil {
			return err
		}
		in := inputs[ref.MapKey()]
		switch {
		case !found && in == nil:
		case !found && in != nil:
			if err := plan.open(in); err != nil {
				return err
			}
			rows++
		case in == nil:
			plan.closeSpan(k, sp)
			rows--
		case bytes.Equal(sp.pool, in.PoolKeyHash) &&
			sp.stake == uint64(in.Stake) &&
			sp.flags == flag(in.Owner, stakeOwner)|flag(in.Registered, stakeRegistered):
		default:
			plan.closeSpan(k, sp)
			if err := plan.open(in); err != nil {
				return err
			}
		}
	}
	for key, in := range inputs {
		if _, ok := handled[key]; !ok {
			return fmt.Errorf(
				"utxoset: stake input of %d:%x is not among the candidates",
				in.CredentialTag, in.StakingKey,
			)
		}
	}
	for _, pool := range c.ExcludedPools {
		if len(pool) != badgerutxo.RewardHashLen {
			continue
		}
		prefix := append(badgerutxo.RewardStakeSpanPrefix(), pool...)
		var found []struct {
			k  []byte
			sp stakeSpan
		}
		err := b.s.store.Rows(prefix, func(k, v []byte) error {
			sp, err := decodeStakeSpan(k, v)
			if err != nil {
				return err
			}
			if sp.last == badgerutxo.RewardSpanOpen {
				found = append(found, struct {
					k  []byte
					sp stakeSpan
				}{bytes.Clone(k), sp})
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, f := range found {
			ref := models.NewStakeCredentialRef(f.sp.tag, f.sp.cred)
			if _, ok := handled[ref.MapKey()]; ok {
				continue
			}
			plan.closeSpan(f.k, f.sp)
			rows--
		}
	}
	if rows < 0 {
		return fmt.Errorf("utxoset: stake delta of epoch %d leaves %d rows", epoch, rows)
	}
	b.rows = append(b.rows, plan.puts()...)
	b.closed = append(b.closed, plan.closed...)
	mark := stakeMark{
		live: true, captured: c.CapturedSlot, boundary: c.BoundarySlot,
		rows: uint64(rows),
	}
	b.putMark(epoch, mark.slot(), mark)
	b.spanStaged = true
	return nil
}

// openSpan returns the open span of ref and its key through the open-span
// index.
func (b *rewardInputRows) openSpan(
	ref models.StakeCredentialRef,
) (stakeSpan, []byte, bool, error) {
	idx, ok, err := b.get(badgerutxo.OpenSpanKey(ref.Tag, ref.Key))
	if err != nil || !ok {
		return stakeSpan{}, nil, false, err
	}
	pool, first, err := badgerutxo.DecodeOpenSpan(idx)
	if err != nil {
		return stakeSpan{}, nil, false, err
	}
	k, err := badgerutxo.RewardStakeSpanKey(pool, ref.Tag, ref.Key, first)
	if err != nil {
		return stakeSpan{}, nil, false, err
	}
	v, ok, err := b.get(k)
	if err != nil {
		return stakeSpan{}, nil, false, err
	}
	if !ok {
		return stakeSpan{}, nil, false, fmt.Errorf(
			"utxoset: open span index names a missing span of %d:%x",
			ref.Tag, ref.Key,
		)
	}
	sp, err := decodeStakeSpan(k, v)
	if err != nil {
		return stakeSpan{}, nil, false, err
	}
	if sp.last != badgerutxo.RewardSpanOpen {
		return stakeSpan{}, nil, false, fmt.Errorf(
			"utxoset: open span index names a closed span of %d:%x",
			ref.Tag, ref.Key,
		)
	}
	return sp, k, true, nil
}

// pruneSpans drops the marks of the epochs below below and the spans that
// closed before it, without journal entries, as the prune of the full rows
// does. A span that is still open stays whatever epoch it started in.
func (b *rewardInputRows) pruneSpans(below uint64) error {
	if err := b.loadMarks(); err != nil {
		return err
	}
	var gone []uint64
	for e := range b.marks {
		if e < below {
			gone = append(gone, e)
		}
	}
	slices.Sort(gone)
	for _, e := range gone {
		b.rows = append(b.rows, badgerutxo.RowPut{
			Key: badgerutxo.RewardStakeEpochKey(e), Delete: true,
			SkipJournal: true,
		})
		delete(b.marks, e)
	}
	drop := func(span, idx []byte) {
		b.rows = append(b.rows,
			badgerutxo.RowPut{Key: span, Delete: true, SkipJournal: true},
			badgerutxo.RowPut{Key: idx, Delete: true, SkipJournal: true},
		)
	}
	err := b.rowsRange(
		badgerutxo.RewardStakeClosedPrefix(), nil,
		binary.BigEndian.AppendUint64(
			[]byte{badgerutxo.RewardStakeClosedTag}, below,
		),
		func(k, _ []byte) error {
			span, _, err := badgerutxo.DecodeRewardStakeClosedKey(k)
			if err != nil {
				return err
			}
			drop(span, bytes.Clone(k))
			return nil
		},
	)
	if err != nil {
		return err
	}
	kept := b.closed[:0]
	for _, c := range b.closed {
		if c.last < below {
			drop(c.span, c.indexed)
			continue
		}
		kept = append(kept, c)
	}
	b.closed = kept
	return nil
}

// stakeMarkRow returns the mark of epoch as asOf sees it.
func (s *Set) stakeMarkRow(
	epoch uint64,
	asOf *uint64,
) (stakeMark, bool, error) {
	v, ok, err := s.rewardRow(badgerutxo.RewardStakeEpochKey(epoch), asOf)
	if err != nil || !ok {
		return stakeMark{}, false, err
	}
	m, err := decodeStakeMark(v)
	return m, err == nil, err
}

// RewardStakeSpans reports whether the stake rows of epoch are held as spans,
// as asOf sees the set, rather than as full rows.
func (s *Set) RewardStakeSpans(epoch uint64, asOf *uint64) (bool, error) {
	m, ok, err := s.stakeMarkRow(epoch, asOf)
	return ok && m.live, err
}

// readStakeSpans returns the stake rows of the marked epoch, ordered by pool,
// credential tag and credential, those of pools lo through hi when both are
// set.
func (s *Set) readStakeSpans(
	epoch uint64,
	m stakeMark,
	lo, hi []byte,
	asOf *uint64,
) ([]*models.RewardStakeInput, error) {
	prefix := badgerutxo.RewardStakeSpanPrefix()
	var from, to []byte
	if lo != nil {
		from = append(bytes.Clone(prefix), lo...)
	}
	if hi != nil {
		to = badgerutxo.KeyAfter(append(bytes.Clone(prefix), hi...))
	}
	var out []*models.RewardStakeInput
	err := s.rewardRowsBetween(
		prefix, from, to, asOf,
		func(k, v []byte) error {
			sp, err := decodeStakeSpan(k, v)
			if err != nil {
				return err
			}
			if !sp.covers(epoch) ||
				(lo != nil && bytes.Compare(sp.pool, lo) < 0) ||
				(hi != nil && bytes.Compare(sp.pool, hi) > 0) {
				return nil
			}
			out = append(out, sp.input(epoch, m))
			return nil
		},
	)
	return out, err
}
