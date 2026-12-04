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
	"encoding/binary"
	"errors"
	"fmt"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
)

// DecodeLegacyAccountForTest decodes r through the account encoding that
// predates CIP-0163 activation provenance.
func DecodeLegacyAccountForTest(r AccountRow) (AccountRow, error) {
	v := encodeAccount(r)
	v = v[:len(v)-9]
	return decodeAccount(credKey(r.Tag, r.Key), v)
}

// DeleteFormatForTest removes the format mark, as a store written before it
// existed lacks it.
func (s *Store) DeleteFormatForTest() error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(formatKey)
	})
}

// UseLegacyGovernanceMarkerForTest leaves only the marker a store wrote
// before proposal and vote rows carried row IDs.
func (s *Store) UseLegacyGovernanceMarkerForTest() error {
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Delete(governanceKey); err != nil {
			return err
		}
		return txn.Set(legacyGovernanceKey, []byte{1})
	})
}

// HasLegacyGovernanceMarkerForTest reports whether the pre-row-ID marker is
// set.
func (s *Store) HasLegacyGovernanceMarkerForTest() (bool, error) {
	var ok bool
	err := s.db.View(func(txn *badger.Txn) error {
		_, err := txn.Get(legacyGovernanceKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// SetBudgetForTest replaces Badger's per-transaction entry and byte limits in
// the plan of a chunked batch. The real limits still apply at commit.
func (s *Store) SetBudgetForTest(entries, bytes int64) {
	s.budgetEntries, s.budgetBytes = entries, bytes
}

// SetAfterChunkForTest sets fn to run between the transactions of a chunked
// batch, after done of them; an error from it stops the batch there.
func (s *Store) SetAfterChunkForTest(fn func(done int) error) {
	s.afterChunk = fn
}

// MidBatchForTest is what a crash between the transactions of a chunked
// batch leaves: the tip, the number of nonce rows and the failure mark. It
// reads without waiting for the batch, which the AfterChunk hook runs inside.
type MidBatchForTest struct {
	Tip      ocommon.Point
	HasTip   bool
	Nonces   int
	Failed   bool
	FailedAt uint64
}

// MidBatchStateForTest reads the state a crash would leave right now.
func (s *Store) MidBatchStateForTest() (MidBatchForTest, error) {
	var m MidBatchForTest
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		if m.Tip, m.HasTip, err = readTip(txn); err != nil {
			return err
		}
		if m.FailedAt, m.Failed, err = readFailed(txn); err != nil {
			return err
		}
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{NonceTag}
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			m.Nonces++
		}
		return nil
	})
	return m, err
}

// UseLegacyRewardBlocksMarkerForTest leaves only the marker a store wrote
// before its reward block rows carried the overlay-inclusive counts.
func (s *Store) UseLegacyRewardBlocksMarkerForTest() error {
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Delete(rewardBlocksKey); err != nil {
			return err
		}
		return txn.Set([]byte("mblkfee"), []byte{1})
	})
}

// HasLegacyRewardBlocksMarkerForTest reports whether the earlier reward
// block marker is set.
func (s *Store) HasLegacyRewardBlocksMarkerForTest() (bool, error) {
	var ok bool
	err := s.db.View(func(txn *badger.Txn) error {
		_, err := txn.Get([]byte("mblkfee"))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// UseLegacyPoolHistoryMarkerForTest leaves only the marker a store wrote
// before its pool events carried an effective slot.
func (s *Store) UseLegacyPoolHistoryMarkerForTest() error {
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Delete(poolHistoryKey); err != nil {
			return err
		}
		return txn.Set([]byte("mpoolhist"), []byte{1})
	})
}

// HasLegacyPoolHistoryMarkerForTest reports whether the earlier pool history
// marker is set.
func (s *Store) HasLegacyPoolHistoryMarkerForTest() (bool, error) {
	var ok bool
	err := s.db.View(func(txn *badger.Txn) error {
		_, err := txn.Get([]byte("mpoolhist"))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// UseLegacyOpCertsMarkerForTest leaves only the marker a store wrote before
// its op-cert counters carried the sequence of the latest observation.
func (s *Store) UseLegacyOpCertsMarkerForTest() error {
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Delete(opCertsKey); err != nil {
			return err
		}
		return txn.Set([]byte("mopcerts"), []byte{1})
	})
}

// HasLegacyOpCertsMarkerForTest reports whether the earlier op-cert marker is
// set.
func (s *Store) HasLegacyOpCertsMarkerForTest() (bool, error) {
	var ok bool
	err := s.db.View(func(txn *badger.Txn) error {
		_, err := txn.Get([]byte("mopcerts"))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// UseLegacyRegistrationHistoryMarkerForTest leaves only the marker a store
// wrote before its stake events carried an effective slot.
func (s *Store) UseLegacyRegistrationHistoryMarkerForTest() error {
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Delete(registrationHistoryKey); err != nil {
			return err
		}
		return txn.Set([]byte("mreghist"), []byte{1})
	})
}

// UseLegacyWitnessSlotsMarkerForTest leaves only the marker a store wrote
// before its witness rows carried an effective slot.
func (s *Store) UseLegacyWitnessSlotsMarkerForTest() error {
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Delete(witnessSlotsKey); err != nil {
			return err
		}
		return txn.Set([]byte("mwitness"), []byte{1})
	})
}

// HasKeyForTest reports whether key is set.
func (s *Store) HasKeyForTest(key []byte) (bool, error) {
	var ok bool
	err := s.db.View(func(txn *badger.Txn) error {
		_, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// SetAfterRollbackStepForTest sets fn to run between the transactions of a
// rollback that needs a pending mark, after done of them; an error from it
// stops the rollback there. Step 0 is after the rows under the undone range
// tombstones are dropped.
func (s *Store) SetAfterRollbackStepForTest(fn func(done int) error) {
	s.afterRollbackStep = fn
}

// PendingRollbackForTest reads the rollback-in-progress mark a crash would
// leave right now.
func (s *Store) PendingRollbackForTest() (ocommon.Point, bool, error) {
	var (
		p  ocommon.Point
		ok bool
	)
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		p, ok, err = readPendingRollback(txn)
		return err
	})
	return p, ok, err
}

// SetAfterBootstrapFlushForTest sets fn to run after a bootstrap has written
// its new contents and before it writes the tip; an error from it stops the
// bootstrap there, as a crash would.
func (s *Store) SetAfterBootstrapFlushForTest(fn func() error) {
	s.afterBootstrapFlush = fn
}

// WithMigrationHookForTest runs fn after each layout migration step; an error
// from it stops the migration there, as a crash would.
func WithMigrationHookForTest(fn func(step string) error) Option {
	return func(s *Store) { s.migrationHook = fn }
}

// WriteRetiredLayoutForTest writes rows and markers in the layout the
// migration retires: reward records carrying a sequence number with their
// index and consumer marks, DRep history rows with their journal entry, the
// pool stake snapshot capture index with headed values, import baselines with
// delegations and their journal entry, and the retired markers. It clears the
// layout mark, as a store from before the migration lacks it.
func (s *Store) WriteRetiredLayoutForTest(
	record RewardRecord,
	snapshot SnapshotRow,
	baselineKey []byte,
	baseline []byte,
	journalSlot uint64,
) error {
	return s.db.Update(func(txn *badger.Txn) error {
		k, err := rewardRecordKey(record)
		if err != nil {
			return err
		}
		v := binary.BigEndian.AppendUint64(nil, record.Amount)
		v = append(v, 0)
		v = binary.BigEndian.AppendUint64(v, 7)
		if err := txn.Set(k, v); err != nil {
			return err
		}
		if err := txn.Set(append([]byte("mrwq"), 0, 0, 0, 0, 0, 0, 0, 7), k); err != nil {
			return err
		}
		sk := snapshotKey(snapshot)
		header := append([]byte{snapshotHeaderMark}, binary.BigEndian.AppendUint64(nil, 55)...)
		if err := txn.Set(sk, append(header, snapshot.Value...)); err != nil {
			return err
		}
		idx := append(binary.BigEndian.AppendUint64([]byte{retiredSnapshotSlotTag}, 55), sk[1:]...)
		if err := txn.Set(idx, nil); err != nil {
			return err
		}
		hist := append(binary.BigEndian.AppendUint64([]byte{retiredDRepHistoryTag}, journalSlot), 2)
		if err := txn.Set(hist, nil); err != nil {
			return err
		}
		if err := txn.Set(stateJournalKey(journalSlot, hist), []byte{0}); err != nil {
			return err
		}
		if err := txn.Set(baselineKey, baseline); err != nil {
			return err
		}
		if err := txn.Set(
			stateJournalKey(journalSlot, baselineKey), append([]byte{1}, baseline...),
		); err != nil {
			return err
		}
		for _, m := range retiredMarkers {
			if err := txn.Set(m, []byte{1}); err != nil {
				return err
			}
		}
		return txn.Delete(layoutKey)
	})
}

// RetiredKeysForTest lists the keys the layout migration retires that the
// store still holds.
func (s *Store) RetiredKeysForTest() ([]string, error) {
	var out []string
	err := s.db.View(func(txn *badger.Txn) error {
		for _, m := range retiredMarkers {
			if _, err := txn.Get(m); err == nil {
				out = append(out, string(m))
			} else if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
		}
		for _, p := range retiredPrefixes {
			if err := eachPrefix(txn, p, func(k, _ []byte) error {
				out = append(out, fmt.Sprintf("%x", k))
				return nil
			}); err != nil {
				return err
			}
		}
		return eachPrefix(txn, []byte{StateJournalTag}, func(k, _ []byte) error {
			if len(k) > 9 && k[9] == retiredDRepHistoryTag {
				out = append(out, fmt.Sprintf("%x", k))
			}
			return nil
		})
	})
	return out, err
}

// RawValueForTest returns the value stored under key.
func (s *Store) RawValueForTest(key []byte) ([]byte, bool, error) {
	var v []byte
	var ok bool
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		ok = true
		v, err = item.ValueCopy(nil)
		return err
	})
	return v, ok, err
}

// StateJournalKeyForTest is the state journal key of the row under pk at slot.
func StateJournalKeyForTest(slot uint64, pk []byte) []byte {
	return stateJournalKey(slot, pk)
}

// SnapshotKeyForTest is the key of r.
func SnapshotKeyForTest(r SnapshotRow) []byte { return snapshotKey(r) }

// RewardRecordKeyForTest is the key of r.
func RewardRecordKeyForTest(r RewardRecord) ([]byte, error) {
	return rewardRecordKey(r)
}

// PutRawForTest stores value under key.
func (s *Store) PutRawForTest(key, value []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, value)
	})
}

// StopIndexBuildAfterForTest makes the output index build of a store opened
// with it stop with err once n batches are written.
func StopIndexBuildAfterForTest(n int, err error) Option {
	return func(s *Store) {
		s.afterIndexBatch = func(done int) error {
			if done >= n {
				return err
			}
			return nil
		}
	}
}

// TopSeeksForTest returns how many journal and state journal scans have
// started at the top of their prefix since the process began.
func TopSeeksForTest() uint64 {
	return topSeeks.Load()
}

// RawSetAccountForTest writes an account row outside the store's write
// transaction, as a writer that skips the DRep power rows would.
func (s *Store) RawSetAccountForTest(r AccountRow) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return setAccount(txn, r.Tag, r.Key, &r)
	})
}

// auditPoolStake fails when the maintained rows differ from a recompute.
func (s *Store) auditPoolStake(txn *badger.Txn) error {
	want, err := s.recomputePoolStake(txn, nil)
	if err != nil {
		return err
	}
	got := poolStakeState{}
	err = eachPrefix(txn, []byte{PoolStakeTag}, func(k, v []byte) error {
		if len(k) < 2 || int(k[1]) != len(k)-2 {
			return errors.New("badgerutxo: malformed pool stake key")
		}
		stake, delegators, funded, err := decodePoolStake(v)
		got[string(k[2:])] = poolDelta{ //nolint:gosec // lovelace and counts fit int64
			int64(stake), int64(delegators), int64(funded), //nolint:gosec // lovelace and counts fit int64
		}
		return err
	})
	if err != nil {
		return err
	}
	if len(got) != len(want.pools) {
		return fmt.Errorf(
			"badgerutxo: %d pool stake rows kept, %d recomputed",
			len(got), len(want.pools),
		)
	}
	for pool, w := range want.pools {
		if g, ok := got[pool]; !ok || g != w {
			return fmt.Errorf(
				"badgerutxo: pool %x holds %+v, recomputed %+v", pool, g, w,
			)
		}
	}
	gotExp := map[poolExpKey]poolDelta{}
	err = eachPrefix(txn, []byte{PoolExpiringTag}, func(k, v []byte) error {
		if len(k) < 10 || int(k[1]) != len(k)-10 {
			return errors.New("badgerutxo: malformed pool expiring key")
		}
		stake, delegators, funded, err := decodePoolStake(v)
		gotExp[poolExpKey{string(k[2 : len(k)-8]), binary.BigEndian.Uint64(k[len(k)-8:])}] = poolDelta{ //nolint:gosec // lovelace and counts fit int64
			int64(stake), int64(delegators), int64(funded), //nolint:gosec // lovelace and counts fit int64
		}
		return err
	})
	if err != nil {
		return err
	}
	if len(gotExp) != len(want.expiring) {
		return fmt.Errorf(
			"badgerutxo: %d pool expiring rows kept, %d recomputed",
			len(gotExp), len(want.expiring),
		)
	}
	for k, w := range want.expiring {
		if g, ok := gotExp[k]; !ok || g != w {
			return fmt.Errorf(
				"badgerutxo: pool %x expiring at %d holds %+v, recomputed %+v",
				k.pool, k.exp, g, w,
			)
		}
	}
	gotIndex := map[string]struct{}{}
	err = eachPrefix(txn, []byte{AccountExpiryTag}, func(k, _ []byte) error {
		gotIndex[string(k)] = struct{}{}
		return nil
	})
	if err != nil {
		return err
	}
	if len(gotIndex) != len(want.index) {
		return fmt.Errorf(
			"badgerutxo: %d account expiry keys kept, %d recomputed",
			len(gotIndex), len(want.index),
		)
	}
	for k := range want.index {
		if _, ok := gotIndex[k]; !ok {
			return fmt.Errorf("badgerutxo: account expiry key %x missing", k)
		}
	}
	return nil
}

// AuditPoolStake fails when the maintained pool stake rows differ from a
// recompute from the account and stake sum rows. It reads every account, so
// only tests and checks call it. It reports nothing while the rows are not
// kept.
func (s *Store) AuditPoolStake() error {
	return s.view(func(txn *badger.Txn) error {
		if _, err := txn.Get(poolStakeKey); err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return nil
			}
			return err
		}
		return s.auditPoolStake(txn)
	})
}

// PoolStakeKept reports whether the store keeps pool stake rows that agree
// with their inputs.
func (s *Store) PoolStakeKept() (bool, error) {
	return s.hasMarker(poolStakeKey)
}

// auditPower fails when the maintained rows differ from a recompute.
func (s *Store) auditPower(txn *badger.Txn) error {
	want, err := s.recomputePower(txn, nil)
	if err != nil {
		return err
	}
	gotContribs := make(map[string]contribution)
	err = eachPrefix(txn, []byte{DRepContribTag}, func(k, v []byte) error {
		c, err := decodeContribution(v)
		gotContribs[string(k[1:])] = c
		return err
	})
	if err != nil {
		return err
	}
	if len(gotContribs) != len(want.contribs) {
		return fmt.Errorf(
			"badgerutxo: %d DRep contributions kept, %d recomputed",
			len(gotContribs), len(want.contribs),
		)
	}
	for k, w := range want.contribs {
		if g, ok := gotContribs[k]; !ok || g != w {
			return fmt.Errorf(
				"badgerutxo: DRep contribution of %x is %+v, recomputed %+v",
				k, g, w,
			)
		}
	}
	gotTotals := make(map[drepRef]powerDelta)
	err = eachPrefix(txn, []byte{DRepPowerTag}, func(k, v []byte) error {
		d, err := decodeDRepRef(k[1], k[2:])
		if err != nil {
			return err
		}
		power, count, err := decodePower(v)
		gotTotals[d] = powerDelta{int64(power), int64(count)} //nolint:gosec // lovelace and counts fit int64
		return err
	})
	if err != nil {
		return err
	}
	if len(gotTotals) != len(want.totals) {
		return fmt.Errorf(
			"badgerutxo: %d DRep totals kept, %d recomputed",
			len(gotTotals), len(want.totals),
		)
	}
	for d, w := range want.totals {
		if g, ok := gotTotals[d]; !ok || g != w {
			return fmt.Errorf(
				"badgerutxo: DRep %d/%x holds %+v, recomputed %+v",
				d.typ, d.drep, g, w,
			)
		}
	}
	gotPending := make(map[pendingKey]uint64)
	err = eachPrefix(txn, []byte{DRepPendingTag}, func(k, v []byte) error {
		if len(k) < 11 || len(v) != 8 {
			return errors.New("badgerutxo: malformed DRep pending row")
		}
		d, err := decodeDRepRef(k[9], k[10:])
		gotPending[pendingKey{binary.BigEndian.Uint64(k[1:]), d}] = binary.BigEndian.Uint64(v)
		return err
	})
	if err != nil {
		return err
	}
	if len(gotPending) != len(want.pending) {
		return fmt.Errorf(
			"badgerutxo: %d DRep pending rows kept, %d recomputed",
			len(gotPending), len(want.pending),
		)
	}
	for k, w := range want.pending {
		if g, ok := gotPending[k]; !ok || g != w {
			return fmt.Errorf(
				"badgerutxo: DRep %d/%x pending of epoch %d holds %d, recomputed %d",
				k.drep.typ, k.drep.drep, k.epoch, g, w,
			)
		}
	}
	return auditExpiringPower(txn, want)
}

// auditExpiringPower fails when the expiration rows differ from want.
func auditExpiringPower(txn *badger.Txn, want *powerState) error {
	gotExpiring := make(map[expiringRef]powerDelta)
	err := eachPrefix(txn, []byte{DRepExpiringTag}, func(k, v []byte) error {
		if len(k) < 11 {
			return errors.New("badgerutxo: malformed DRep expiring key")
		}
		d, err := decodeDRepRef(k[1], k[2:len(k)-8])
		if err != nil {
			return err
		}
		power, count, err := decodePower(v)
		gotExpiring[expiringRef{d, binary.BigEndian.Uint64(k[len(k)-8:])}] = powerDelta{int64(power), int64(count)} //nolint:gosec // lovelace and counts fit int64
		return err
	})
	if err != nil {
		return err
	}
	if len(gotExpiring) != len(want.expiring) {
		return fmt.Errorf(
			"badgerutxo: %d DRep expiring rows kept, %d recomputed",
			len(gotExpiring), len(want.expiring),
		)
	}
	for r, w := range want.expiring {
		if g, ok := gotExpiring[r]; !ok || g != w {
			return fmt.Errorf(
				"badgerutxo: DRep %d/%x expiring at %d holds %+v, recomputed %+v",
				r.drep.typ, r.drep.drep, r.exp, g, w,
			)
		}
	}
	gotPending := make(map[expiringPendingKey]uint64)
	err = eachPrefix(txn, []byte{DRepExpiringPendingTag}, func(k, v []byte) error {
		if len(k) < 19 || len(v) != 8 {
			return errors.New("badgerutxo: malformed DRep expiring pending row")
		}
		d, err := decodeDRepRef(k[9], k[10:len(k)-8])
		gotPending[expiringPendingKey{
			binary.BigEndian.Uint64(k[1:]),
			expiringRef{d, binary.BigEndian.Uint64(k[len(k)-8:])},
		}] = binary.BigEndian.Uint64(v)
		return err
	})
	if err != nil {
		return err
	}
	if len(gotPending) != len(want.expiringPending) {
		return fmt.Errorf(
			"badgerutxo: %d DRep expiring pending rows kept, %d recomputed",
			len(gotPending), len(want.expiringPending),
		)
	}
	for k, w := range want.expiringPending {
		if g, ok := gotPending[k]; !ok || g != w {
			return fmt.Errorf(
				"badgerutxo: DRep %d/%x pending of epoch %d expiring at %d holds %d, recomputed %d",
				k.ref.drep.typ, k.ref.drep.drep, k.epoch, k.ref.exp, g, w,
			)
		}
	}
	return nil
}

// AuditDRepPower fails when the maintained DRep power rows differ from a
// recompute from the account, sum and reward output rows. It reads every
// account, so only tests and checks call it. It reports nothing while the
// rows are not kept.
func (s *Store) AuditDRepPower() error {
	return s.view(func(txn *badger.Txn) error {
		if _, err := txn.Get(drepPowerKey); err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return nil
			}
			return err
		}
		return s.auditPower(txn)
	})
}

// DRepPowerKept reports whether the store keeps DRep power rows that agree
// with their inputs.
func (s *Store) DRepPowerKept() (bool, error) {
	return s.hasMarker(drepPowerKey)
}

func decodeDRepRef(typ uint8, rest []byte) (drepRef, error) {
	if len(rest) < 1 || int(rest[0]) != len(rest)-1 {
		return drepRef{}, errors.New("badgerutxo: malformed DRep power key")
	}
	return drepRef{typ: typ, drep: string(rest[1:])}, nil
}
