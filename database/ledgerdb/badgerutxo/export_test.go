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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/database/internal/badgermem"
	"github.com/blinklabs-io/dingo/internal/diskspace"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
)

// WithRetryNotifyForTest observes the retry Open makes after an empty
// memtable: afterFailedAttempt runs once the first attempt has released its
// directory lock, lockBusy each time the wait then finds that lock held.
func WithRetryNotifyForTest(afterFailedAttempt, lockBusy func()) Option {
	return func(s *Store) {
		s.retryNotify = badgermem.Notify{
			AfterFailedAttempt: afterFailedAttempt,
			LockBusy:           lockBusy,
		}
	}
}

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

// BatchKeyVersionForTest is one retained Badger version of a batch key.
type BatchKeyVersionForTest struct {
	Version uint64
	Value   []byte
	Deleted bool
}

// BatchVersionsSinceForTest reads the actual retained commit versions of the tip,
// failure mark and nonces. Their versions show which native transactions
// wrote them even after the entire batch has finished.
func (s *Store) BatchVersionsSinceForTest(after uint64) (
	tips, marks, nonces []BatchKeyVersionForTest, err error,
) {
	err = s.db.View(func(txn *badger.Txn) error {
		for _, family := range []struct {
			prefix []byte
			out    *[]BatchKeyVersionForTest
		}{
			{tipKey, &tips},
			{failedKey, &marks},
			{[]byte{NonceTag}, &nonces},
		} {
			opts := badger.DefaultIteratorOptions
			opts.AllVersions = true
			opts.SinceTs = after
			opts.PrefetchValues = false
			opts.Prefix = family.prefix
			it := txn.NewIterator(opts)
			for it.Rewind(); it.Valid(); it.Next() {
				item := it.Item()
				entry := BatchKeyVersionForTest{
					Version: item.Version(),
					Deleted: item.IsDeletedOrExpired(),
				}
				if !entry.Deleted {
					value, err := item.ValueCopy(nil)
					if err != nil {
						it.Close()
						return err
					}
					entry.Value = value
				}
				*family.out = append(*family.out, entry)
			}
			it.Close()
		}
		return nil
	})
	return tips, marks, nonces, err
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

// EmptyStateJournalValueForTest corrupts one entry in rollback order. The
// returned function restores the original value after the store reopens.
func (s *Store) EmptyStateJournalValueForTest(
	slot uint64, offset int,
) (func(*Store) error, error) {
	var key []byte
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{StateJournalTag}
		opts.PrefetchValues = false
		opts.Reverse = true
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(slotKey(StateJournalTag, ^uint64(0))); it.Valid(); it.Next() {
			if binary.BigEndian.Uint64(it.Item().Key()[1:]) <= slot {
				break
			}
			if offset == 0 {
				key = it.Item().KeyCopy(nil)
				return nil
			}
			offset--
		}
		return errors.New("state journal does not reach the interrupted chunk")
	})
	if err != nil {
		return nil, err
	}
	return s.emptyRollbackFixtureValue(key)
}

// EmptyJournalRecordForTest corrupts the journal record advancing to point.
func (s *Store) EmptyJournalRecordForTest(point ocommon.Point) (func(*Store) error, error) {
	var key []byte
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{JournalTag}
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(opts.Prefix); it.Valid(); it.Next() {
			var record journalRecord
			if err := it.Item().Value(func(value []byte) error {
				var err error
				record, err = decodeRecord(value)
				return err
			}); err != nil {
				return err
			}
			if record.advancesTip && samePoint(record.point, point) {
				key = it.Item().KeyCopy(nil)
				return nil
			}
		}
		return ErrPointNotInJournal
	})
	if err != nil {
		return nil, err
	}
	return s.emptyRollbackFixtureValue(key)
}

func (s *Store) emptyRollbackFixtureValue(key []byte) (func(*Store) error, error) {
	var original []byte
	if err := s.db.Update(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		original, err = item.ValueCopy(nil)
		if err != nil {
			return err
		}
		return txn.Set(key, nil)
	}); err != nil {
		return nil, err
	}
	return func(reopened *Store) error {
		return reopened.db.Update(func(txn *badger.Txn) error {
			return txn.Set(key, original)
		})
	}, nil
}

// RewriteOutputForTest changes the Badger key version without changing the
// output, so a transaction already undoing it conflicts at commit.
func (s *Store) RewriteOutputForTest(output Output) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(utxoKey(output.Ref), output.Cbor)
	})
}

// OnReadBlockedForTest sets f to run when a read must wait for a chunked
// batch to end. Call it before any read starts.
func (s *Store) OnReadBlockedForTest(f func()) {
	s.onReadBlocked = f
}

// OnReleaseWaitForTest sets f to run when releasing a snapshot must wait for
// a read in flight.
func (s *Store) OnReleaseWaitForTest(f func()) {
	s.snap.mu.Lock()
	defer s.snap.mu.Unlock()
	s.snap.onReleaseWait = f
}

// DurableVersionForTest reads Badger's last committed write version.
func (s *Store) DurableVersionForTest() uint64 {
	return s.db.MaxVersion()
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

// OpenWithBadgerOptionsForTest opens the backing database with test-specific
// storage limits. The caller initializes the ledger state through Bootstrap.
func OpenWithBadgerOptionsForTest(opts badger.Options, options ...Option) (*Store, error) {
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, availableBytes: diskspace.Available}
	for _, option := range options {
		option(s)
	}
	return s, nil
}

// RawTipPresentForTest reports whether Badger holds a tip, including
// during an incomplete bootstrap.
func (s *Store) RawTipPresentForTest() (bool, error) {
	_, found, err := s.RawValueForTest(tipKey)
	return found, err
}

// ApplyLayoutMigrationThroughForTest runs the migration prefix ending at
// stop, without committing the layout mark installed by Open.
func (s *Store) ApplyLayoutMigrationThroughForTest(stop string) error {
	for _, step := range s.layoutMigrationSteps() {
		if err := step.run(); err != nil {
			return fmt.Errorf("%s: %w", step.name, err)
		}
		if step.name == stop {
			return nil
		}
	}
	return fmt.Errorf("unknown layout migration step %q", stop)
}

// LayoutStampForTest reads the layout marker without running the migration.
func (s *Store) LayoutStampForTest() ([]byte, bool, error) {
	return s.RawValueForTest(layoutKey)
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

// RestoredKeysOrderedForTest returns how many journal-restored rows reads as
// of a slot have put in key order.
func (s *Store) RestoredKeysOrderedForTest() uint64 {
	return s.restoredKeysOrdered.Load()
}

// DeleteRawForTest deletes key.
func (s *Store) DeleteRawForTest(key []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(key)
	})
}

// StoredSlotsForTest returns the slot of every key Badger still stores a
// version of under tag, deleted or not, in key order. A key too short to hold
// a slot is reported as the largest slot.
func (s *Store) StoredSlotsForTest(tag byte) ([]uint64, error) {
	var out []uint64
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{tag}
		opts.PrefetchValues = false
		opts.AllVersions = true
		it := txn.NewIterator(opts)
		defer it.Close()
		var last []byte
		for it.Rewind(); it.Valid(); it.Next() {
			k := it.Item().Key()
			if last != nil && bytes.Equal(k, last) {
				continue
			}
			last = append(last[:0], k...)
			if len(k) < 9 {
				// A key too short to hold a slot is not a row.
				out = append(out, ^uint64(0))
				continue
			}
			out = append(out, binary.BigEndian.Uint64(k[1:9]))
		}
		return nil
	})
	return out, err
}

// BeginReclaimForTest leaves the store as a reclaim of the ranges of tag
// holding positions does when it stops before dropping them.
func (s *Store) BeginReclaimForTest(tag byte, positions ...uint64) error {
	var f reclaimedFamily
	for _, g := range reclaimedFamilies {
		if g.tag == tag {
			f = g
		}
	}
	if f.tag != tag {
		return fmt.Errorf("no reclaimed family %q", tag)
	}
	var prefixes [][]byte
	for _, pos := range positions {
		prefixes = append(prefixes, f.prefix(pos>>f.bits))
	}
	v, err := encodeReclaimPrefixes(prefixes)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		for _, p := range prefixes {
			if err := txn.Set(p, []byte{1}); err != nil {
				return err
			}
		}
		return txn.Set(reclaimKey, v)
	})
}

// SkipDropPrefixForTest makes the reclaim's DropPrefix a no-op that reports
// success, as badger's does when its level 0 compaction fails, until restore
// is called.
func SkipDropPrefixForTest() (restore func()) {
	prev := dropPrefixes
	dropPrefixes = func(*badger.DB, ...[]byte) error { return nil }
	return func() { dropPrefixes = prev }
}

// ReclaimPrefixForTest is the placeholder key a reclaim writes for the range
// of tag holding pos.
func ReclaimPrefixForTest(tag byte, pos uint64) []byte {
	for _, f := range reclaimedFamilies {
		if f.tag == tag {
			return f.prefix(pos >> f.bits)
		}
	}
	return nil
}

// ReclaimPendingForTest reports whether a reclaim is recorded as under way.
func (s *Store) ReclaimPendingForTest() (bool, error) {
	return s.HasKeyForTest(reclaimKey)
}

// ReclaimRangeSlotsForTest is the number of slots in one reclaimed range.
const ReclaimRangeSlotsForTest = uint64(1) << reclaimSlotBits

// MaxBatchCountForTest is the most writes one badger transaction holds.
func (s *Store) MaxBatchCountForTest() int64 { return s.db.MaxBatchCount() }

// DeleteMarkersBeforePruneStartForTest returns how many deleted keys of the
// family under tag a prune steps over before its first live key: the keys at
// or after the place its scan starts whose newest version is a delete marker.
func (s *Store) DeleteMarkersBeforePruneStartForTest(tag byte) (int, error) {
	var n int
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{tag}
		opts.PrefetchValues = false
		opts.AllVersions = true
		it := txn.NewIterator(opts)
		defer it.Close()
		if err := seekPruneStart(txn, it, tag); err != nil {
			return err
		}
		var last []byte
		for ; it.Valid(); it.Next() {
			k := it.Item().Key()
			// Versions of a key come newest first; only the newest says
			// whether the key is live.
			if last != nil && string(k) == string(last) {
				continue
			}
			if !it.Item().IsDeletedOrExpired() {
				return nil
			}
			last = it.Item().KeyCopy(last[:0])
			n++
		}
		return nil
	})
	return n, err
}

// FamilySlotsForTest returns the slot in the key of every live row of the
// family under tag, whose keys are the tag followed by a big-endian slot.
func (s *Store) FamilySlotsForTest(tag byte) ([]uint64, error) {
	var slots []uint64
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{tag}
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) < 9 {
				return fmt.Errorf("badgerutxo: short key %x", k)
			}
			slots = append(slots, binary.BigEndian.Uint64(k[1:9]))
		}
		return nil
	})
	return slots, err
}

// LateSlotsForTest returns the slots of the family under tag that hold a late
// slot marker.
func (s *Store) LateSlotsForTest(tag byte) ([]uint64, error) {
	var slots []uint64
	err := s.db.View(func(txn *badger.Txn) error {
		_, marks, err := scanLateSlots(txn, tag, math.MaxUint64)
		for _, m := range marks {
			slots = append(
				slots, binary.BigEndian.Uint64(m.key[len(m.key)-8:]),
			)
		}
		return err
	})
	return slots, err
}

// DropLateMarksAfterForTest reads the late slot markers of the family under
// tag as a prune does, runs between, and then drops the markers read.
func (s *Store) DropLateMarksAfterForTest(tag byte, between func()) error {
	var marks []lateMark
	if err := s.db.View(func(txn *badger.Txn) error {
		var err error
		_, marks, err = scanLateSlots(txn, tag, math.MaxUint64)
		return err
	}); err != nil {
		return err
	}
	between()
	return s.dropLateMarks(marks)
}

// BadgerOptionsForTest returns the options the store's Badger database
// opened with.
func (s *Store) BadgerOptionsForTest() badger.Options {
	return s.db.Opts()
}

// UpdateForTest runs a write transaction that sets key to value and calls
// between before it commits.
func (s *Store) UpdateForTest(key, value []byte, between func()) error {
	return s.update(func(txn *badger.Txn) error {
		if err := txn.Set(key, value); err != nil {
			return err
		}
		between()
		return nil
	})
}

// BumpJournalSeqForTest advances the next journal sequence number in its own
// transaction, as a block apply's journal append does.
func (s *Store) BumpJournalSeqForTest() error {
	return s.db.Update(func(txn *badger.Txn) error {
		seq, err := readJournalSeq(txn)
		if err != nil {
			return err
		}
		return txn.Set(seqKey, binary.BigEndian.AppendUint64(nil, seq+1))
	})
}

// JournalSeqForTest returns the next journal sequence number.
func (s *Store) JournalSeqForTest() (uint64, error) {
	var seq uint64
	err := s.view(func(txn *badger.Txn) error {
		var err error
		seq, err = readJournalSeq(txn)
		return err
	})
	return seq, err
}
