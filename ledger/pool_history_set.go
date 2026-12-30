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
	"context"
	"math"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// PoolEventSyntheticPosition positions a retirement a snapshot import wrote
// without a certificate: it follows every other event of its slot.
const PoolEventSyntheticPosition = math.MaxUint64

// poolEventInForcePosition positions a registration ImportPoolsInForce wrote
// without a certificate: it follows every certificate of its slot, so it
// replaces none of them, and precedes a synthetic retirement.
const poolEventInForcePosition = PoolEventSyntheticPosition - 1

// PoolEventPosition orders the events of one slot as the metadata store
// does: by the transaction's index in the block, then the certificate's
// index in the transaction.
func PoolEventPosition(blockIndex, certIndex uint32) uint64 {
	return uint64(blockIndex)<<32 | uint64(certIndex)
}

// PoolEvent is a pool registration or retirement certificate, as the
// metadata store's pool_registration and pool_retirement rows keep it.
// Registration is nil for a retirement, which takes effect at RetiringEpoch.
//
// Slot is the slot the certificate was applied at, which journals and rolls
// it back. A certificate of a Leios closure takes effect at the closure's
// context slot instead, EffectiveSlot, which is zero when it is Slot.
type PoolEvent struct {
	Slot          uint64
	Position      uint64
	Registration  *models.PoolRegistration
	RetiringEpoch uint64
	EffectiveSlot uint64
}

// effective is the slot the certificate takes effect at.
func (e PoolEvent) effective() uint64 {
	if e.EffectiveSlot != 0 {
		return e.EffectiveSlot
	}
	return e.Slot
}

// poolEventBeforeEffective reports whether a is ordered before b by the
// order the metadata store's Leios-aware pool reads rank certificates in:
// effective slot, then applied slot, then position.
func poolEventBeforeEffective(a, b PoolEvent) bool {
	if a.effective() != b.effective() {
		return a.effective() < b.effective()
	}
	return poolEventBefore(a, b)
}

// byEffectiveSlot returns events in effective order.
func byEffectiveSlot(events []PoolEvent) []PoolEvent {
	out := slices.Clone(events)
	slices.SortStableFunc(out, func(a, b PoolEvent) int {
		switch {
		case poolEventBeforeEffective(a, b):
			return -1
		case poolEventBeforeEffective(b, a):
			return 1
		}
		return 0
	})
	return out
}

// PoolEventChange is a pool event a commit applied.
type PoolEventChange struct {
	Pool  []byte
	Event PoolEvent
}

// PoolHistoryReader serves pool certificate events from a live UTxO set.
type PoolHistoryReader interface {
	// PoolHistoryLoaded reports whether the reader holds every event up to
	// its tip; until it does, the set does not serve the reads.
	PoolHistoryLoaded() (bool, error)
	// PoolHistory returns every event of pool, oldest first.
	PoolHistory(pool []byte) ([]PoolEvent, error)
}

// poolEventBefore reports whether a is ordered before b. Two events never
// share a slot and a position.
func poolEventBefore(a, b PoolEvent) bool {
	return a.Slot < b.Slot || (a.Slot == b.Slot && a.Position < b.Position)
}

// poolHistoryReader returns the set's pool history reader once it holds the
// history, or nil when the set does not serve them.
func (ls *LedgerState) poolHistoryReader(txn ledgerdb.Txn) PoolHistoryReader {
	if ls.accountReader(txn) == nil || ls.utxoSetFailed.Load() {
		return nil
	}
	if _, mode := ls.utxoSetReader(); !mode {
		return nil
	}
	r, ok := ls.readSet(txn).(PoolHistoryReader)
	if !ok {
		return nil
	}
	if !ls.poolHistoryLoaded.Load() {
		loaded, err := r.PoolHistoryLoaded()
		if err != nil || !loaded {
			return nil
		}
		ls.poolHistoryLoaded.Store(true)
	}
	return r
}

// stagedPoolHistory is the pool certificate events of the batches one read
// sees, indexed by pool. A read takes it once: an apply chunk is one
// transaction, so its batch can hold thousands of events of one pool, and a
// read of every pool would otherwise copy every batch and scan every staged
// event for each pool, and for each staged event of the pool.
type stagedPoolHistory struct {
	// batches is the batches' rollbacks and pool events, in staging order.
	batches []stagedPoolBatch
	// rollsBack reports whether any batch rolls the set back.
	rollsBack bool
	// byPool is where each pool's staged events are, in staging order.
	byPool map[string][]stagedPoolRef
	// pools is the pools with a staged event, in the order first staged.
	pools [][]byte
}

type stagedPoolBatch struct {
	rollbackTo *uint64
	events     []PoolEventChange
}

type stagedPoolRef struct {
	batch, index int
}

// stagedPoolHistory returns the pool events of the batches txn sees, and
// the count of batches begun applying to the set as it took them.
func (ls *LedgerState) stagedPoolHistory(
	txn ledgerdb.Txn,
) (*stagedPoolHistory, uint64) {
	ls.utxoSetApplyMu.RLock()
	defer ls.utxoSetApplyMu.RUnlock()
	applies := ls.utxoSetApplies.Load()
	batches := ls.stagedBatchesSeenBy(txn)
	ls.utxoSetMu.Lock()
	defer ls.utxoSetMu.Unlock()
	h := &stagedPoolHistory{
		batches: make([]stagedPoolBatch, 0, len(batches)),
		byPool:  make(map[string][]stagedPoolRef),
	}
	for i, b := range batches {
		sb := stagedPoolBatch{
			rollbackTo: batchRollbackTo(b),
			events:     slices.Clone(b.poolEvents),
		}
		h.rollsBack = h.rollsBack || sb.rollbackTo != nil
		// A run of events of one pool, as a block of its re-registrations
		// stages, looks the pool up once.
		for j := 0; j < len(sb.events); {
			pool := sb.events[j].Pool
			refs, ok := h.byPool[string(pool)]
			if !ok {
				h.pools = append(h.pools, bytes.Clone(pool))
			}
			for j < len(sb.events) && bytes.Equal(sb.events[j].Pool, pool) {
				refs = append(refs, stagedPoolRef{batch: i, index: j})
				j++
			}
			h.byPool[string(pool)] = refs
		}
		h.batches = append(h.batches, sb)
	}
	return h, applies
}

func (h *stagedPoolHistory) event(r stagedPoolRef) PoolEvent {
	return h.batches[r.batch].events[r.index].Event
}

// view returns pool's events oldest first: the committed events, cut back by
// each staged rollback, with the staged events laid over them. It is the
// result of applying the batches in order, each its rollback and then its
// events, an event replacing any at its slot and position.
func (h *stagedPoolHistory) view(
	committed []PoolEvent,
	pool []byte,
) []PoolEvent {
	refs := h.byPool[string(pool)]
	if len(refs) == 0 && !h.rollsBack {
		slices.SortFunc(committed, comparePoolEvents)
		return committed
	}
	if !h.rollsBack {
		if out, ok := h.merge(committed, refs); ok {
			return out
		}
	}
	return h.overlay(committed, refs)
}

// merge lays the staged events refs names over committed in one merge of
// the two, when no batch rolls back and each list is in strictly increasing
// slot and position order, so neither holds two events at one slot and
// position. Otherwise it reports false.
func (h *stagedPoolHistory) merge(
	committed []PoolEvent,
	refs []stagedPoolRef,
) ([]PoolEvent, bool) {
	for i := 1; i < len(committed); i++ {
		if !poolEventBefore(committed[i-1], committed[i]) {
			return nil, false
		}
	}
	for i := 1; i < len(refs); i++ {
		if !poolEventBefore(h.event(refs[i-1]), h.event(refs[i])) {
			return nil, false
		}
	}
	out := make([]PoolEvent, 0, len(committed)+len(refs))
	i := 0
	for _, r := range refs {
		s := h.event(r)
		for i < len(committed) && poolEventBefore(committed[i], s) {
			out = append(out, committed[i])
			i++
		}
		if i < len(committed) && !poolEventBefore(s, committed[i]) {
			// The staged event replaces the committed one at its slot and
			// position.
			i++
		}
		out = append(out, s)
	}
	return append(out, committed[i:]...), true
}

// overlay lays the staged events refs names over committed in one pass from
// the newest staged event back: an event survives unless a later batch's
// rollback is below its slot or a later staged event has its slot and
// position.
func (h *stagedPoolHistory) overlay(
	committed []PoolEvent,
	refs []stagedPoolRef,
) []PoolEvent {
	type key struct{ slot, position uint64 }
	replaced := make(map[key]struct{}, len(refs))
	floor := uint64(math.MaxUint64)
	next := len(h.batches) - 1
	// lowerTo lowers floor to the rollbacks of the batches after batch.
	lowerTo := func(batch int) {
		for ; next > batch; next-- {
			if to := h.batches[next].rollbackTo; to != nil {
				floor = min(floor, *to)
			}
		}
	}
	kept := make([]PoolEvent, 0, len(refs))
	for _, r := range slices.Backward(refs) {
		lowerTo(r.batch)
		e := h.event(r)
		k := key{e.Slot, e.Position}
		if _, ok := replaced[k]; !ok && e.Slot <= floor {
			kept = append(kept, e)
		}
		replaced[k] = struct{}{}
	}
	lowerTo(-1)
	events := make([]PoolEvent, 0, len(committed)+len(kept))
	for _, e := range committed {
		if _, ok := replaced[key{e.Slot, e.Position}]; !ok && e.Slot <= floor {
			events = append(events, e)
		}
	}
	slices.Reverse(kept)
	events = append(events, kept...)
	slices.SortFunc(events, comparePoolEvents)
	return events
}

// comparePoolEvents orders events by poolEventBefore.
func comparePoolEvents(a, b PoolEvent) int {
	if poolEventBefore(a, b) {
		return -1
	}
	if poolEventBefore(b, a) {
		return 1
	}
	return 0
}

// stagePoolEvent stages a pool certificate as a history event.
func (ls *LedgerState) stagePoolEvent(
	txn ledgerdb.Txn,
	pool []byte,
	ev PoolEvent,
) {
	ls.stageLedgerChanges(
		txn,
		LedgerChanges{ //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
			PoolEvents: []PoolEventChange{{Pool: bytes.Clone(pool), Event: ev}},
		},
	)
}

// latestPoolRegistrationAt is the registration the metadata store's
// GetPoolVrfKeyHashAtSlot selects: the newest at or before slot.
func latestPoolRegistrationAt(
	events []PoolEvent,
	slot uint64,
) *models.PoolRegistration {
	for _, e := range slices.Backward(events) {
		if e.Registration != nil && e.Slot <= slot {
			return e.Registration
		}
	}
	return nil
}

// registrationAtEffectiveSlot is e's registration with the added slot the
// Leios-aware reads report: the slot the certificate takes effect at.
func registrationAtEffectiveSlot(e *PoolEvent) *models.PoolRegistration {
	c := *e.Registration
	c.AddedSlot = e.effective()
	return &c
}

// latestPoolRegistrationEffectiveAt is the registration the metadata store's
// GetPoolRegistrationsAppliedAtSlot selects: the newest by effective order
// among those applied and in effect at or before slot. A Leios closure takes
// effect at its context slot, before the slot it is applied at; between the
// two the ledger as of slot has not applied it, so it is not yet the
// registration.
func latestPoolRegistrationEffectiveAt(
	events []PoolEvent,
	slot uint64,
) *models.PoolRegistration {
	for _, e := range slices.Backward(byEffectiveSlot(events)) {
		if e.Registration != nil && e.Slot <= slot && e.effective() <= slot {
			return registrationAtEffectiveSlot(&e)
		}
	}
	return nil
}

// earliestPoolRegistrationAt is the registration the metadata store's
// GetPoolEarliestVrfKeyHashAtSlot selects: the oldest at or before slot.
func earliestPoolRegistrationAt(
	events []PoolEvent,
	slot uint64,
) *models.PoolRegistration {
	for _, e := range events {
		if e.Registration != nil && e.Slot <= slot {
			return e.Registration
		}
	}
	return nil
}

// effectivePoolRegistration is the registration the metadata store's
// GetPoolRegistrationsEffectiveForEpoch (sqlstore/pool.go:3071) selects, with
// effective slots below epochStart (<) for the pre-epoch events and within
// [epochStart, snapshotSlot] for the fresh registration: the newest of the
// registrations and the latest retirement, when its epoch has ended, before
// epochStart decides, and a retirement or no event there leaves the oldest
// registration in [epochStart, snapshotSlot]. Only the events applied at or
// before appliedSlot count, as GetPoolRegistrationsAppliedEffectiveForEpoch
// selects with appliedSlot at snapshotSlot.
func effectivePoolRegistration(
	events []PoolEvent,
	epochStart, endedEpoch, snapshotSlot, appliedSlot uint64,
) *models.PoolRegistration {
	var reg, ret *PoolEvent
	ordered := byEffectiveSlot(events)
	for i := range ordered {
		e := &ordered[i]
		if e.effective() >= epochStart {
			break
		}
		if e.Slot > appliedSlot {
			continue
		}
		if e.Registration != nil {
			reg = e
		} else {
			ret = e
		}
	}
	if ret != nil && ret.RetiringEpoch > endedEpoch {
		ret = nil
	}
	if reg != nil && (ret == nil || poolEventBeforeEffective(*ret, *reg)) {
		return registrationAtEffectiveSlot(reg)
	}
	// The fresh registration is the earliest in apply order whose effective
	// slot lies in the window.
	for _, e := range events {
		if e.Registration != nil && e.effective() >= epochStart &&
			e.effective() <= snapshotSlot && e.Slot <= appliedSlot {
			return registrationAtEffectiveSlot(&e)
		}
	}
	return nil
}

// retiringPoolRegistration is the registration the metadata store's
// GetPoolsRetiringAtEpoch (sqlstore/pool.go:3541) refunds: the pool's latest
// registration whose effective slot is before boundary (<), when its latest retirement before boundary is for epoch and
// follows that registration.
func retiringPoolRegistration(
	events []PoolEvent,
	boundary, epoch uint64,
) *models.PoolRegistration {
	var reg, ret *PoolEvent
	ordered := byEffectiveSlot(events)
	for i := range ordered {
		e := &ordered[i]
		if e.effective() >= boundary {
			break
		}
		if e.Registration != nil {
			reg = e
		} else {
			ret = e
		}
	}
	if reg == nil || ret == nil || ret.RetiringEpoch != epoch ||
		poolEventBeforeEffective(*ret, *reg) {
		return nil
	}
	return reg.Registration
}

func (s stagingLedgerDB) GetPoolVrfKeyHashAtSlot(
	poolKeyHash []byte,
	slot uint64,
	txn ledgerdb.Txn,
) ([]byte, bool, error) {
	a, err := setPoolRead(s, txn, func(b *poolBook) (vrfAnswer, error) {
		events, err := b.events(poolKeyHash)
		if err != nil {
			return vrfAnswer{}, err
		}
		return vrfAnswerOf(latestPoolRegistrationAt(events, slot)), nil
	})
	return a.key, a.found, err
}

func (s stagingLedgerDB) GetPoolEarliestVrfKeyHashAtSlot(
	poolKeyHash []byte,
	slot uint64,
	txn ledgerdb.Txn,
) ([]byte, bool, error) {
	a, err := setPoolRead(s, txn, func(b *poolBook) (vrfAnswer, error) {
		events, err := b.events(poolKeyHash)
		if err != nil {
			return vrfAnswer{}, err
		}
		return vrfAnswerOf(earliestPoolRegistrationAt(events, slot)), nil
	})
	return a.key, a.found, err
}

// GetPoolVrfState returns the pool row and latest registration's VRF key.
func (s stagingLedgerDB) GetPoolVrfState(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	txn ledgerdb.Txn,
) (*models.Pool, error) {
	got, err := setPoolRead(s, txn, func(b *poolBook) (*models.Pool, error) {
		return b.pool(pkh[:], true)
	})
	return notFoundIfNil(got, err)
}

// GetPool returns a pool row from its registration and retirement history.
func (s stagingLedgerDB) GetPool(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	includeInactive bool,
	txn ledgerdb.Txn,
) (*models.Pool, error) {
	got, err := setPoolRead(s, txn, func(b *poolBook) (*models.Pool, error) {
		return b.pool(pkh[:], includeInactive)
	})
	return notFoundIfNil(got, err)
}

// GetPoolRegistrations returns the pool's registration certificates, newest first.
func (s stagingLedgerDB) GetPoolRegistrations(
	pkh lcommon.PoolKeyHash,
	txn ledgerdb.Txn,
) ([]lcommon.PoolRegistrationCertificate, error) {
	return setPoolRead(s, txn, func(b *poolBook) ([]lcommon.PoolRegistrationCertificate, error) {
		return b.registrations(pkh)
	})
}

// GetPoolsRetiringAtEpoch returns refunds for pools retiring at the boundary.
func (s stagingLedgerDB) GetPoolsRetiringAtEpoch(
	ctx context.Context,
	epoch uint64,
	boundarySlot uint64,
	txn ledgerdb.Txn,
) ([]models.PoolRetirementRefund, error) {
	return setPoolRead(s, txn, func(b *poolBook) ([]models.PoolRetirementRefund, error) {
		return b.retiringAtEpoch(epoch, boundarySlot)
	})
}

type vrfAnswer struct {
	key   []byte
	found bool
}

func vrfAnswerOf(reg *models.PoolRegistration) vrfAnswer {
	if reg == nil {
		return vrfAnswer{}
	}
	return vrfAnswer{key: bytes.Clone(reg.VrfKeyHash), found: true}
}

// notFoundIfNil gives a pool read the error the metadata store's readers give
// for a pool with no row.
func notFoundIfNil(p *models.Pool, err error) (*models.Pool, error) {
	if err == nil && p == nil {
		return nil, models.ErrPoolNotFound
	}
	return p, err
}
