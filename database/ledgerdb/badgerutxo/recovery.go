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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/pb"
	"google.golang.org/protobuf/proto"
)

// MarkFailed records that the ledger could not apply a commit at slot. The
// lowest slot recorded since the last ClearFailed is kept: every commit from
// it on is suspect.
func (s *Store) MarkFailed(slot uint64) error {
	return s.update(func(txn *badger.Txn) error {
		if cur, ok, err := readFailed(txn); err != nil {
			return err
		} else if ok && cur <= slot {
			return nil
		}
		return txn.Set(failedKey, binary.BigEndian.AppendUint64(nil, slot))
	})
}

// Failed returns the lowest slot MarkFailed recorded; ok is false when none
// is recorded.
func (s *Store) Failed() (slot uint64, ok bool, err error) {
	err = s.view(func(txn *badger.Txn) error {
		slot, ok, err = readFailed(txn)
		return err
	})
	return slot, ok, err
}

// ClearFailed removes the mark MarkFailed left.
func (s *Store) ClearFailed() error {
	return s.update(func(txn *badger.Txn) error {
		if _, ok, err := readFailed(txn); err != nil || !ok {
			return err
		}
		return txn.Delete(failedKey)
	})
}

func readFailed(txn *badger.Txn) (uint64, bool, error) {
	item, err := txn.Get(failedKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	var slot uint64
	err = item.Value(func(v []byte) error {
		if len(v) != 8 {
			return fmt.Errorf("badgerutxo: failure mark is %d bytes", len(v))
		}
		slot = binary.BigEndian.Uint64(v)
		return nil
	})
	return slot, true, err
}

// PointBefore returns the tip the store held before its oldest journaled
// commit at or after slot, which Rollback restores exactly. When no journal
// record is at or after slot but state journal entries lie past the tip, a
// commit stopped before its first record, and the tip is the point before
// it. ok is false when neither is found, so the store never took one. It
// returns ErrRollbackBeyondJournal when the journal does not reach a tip
// below slot.
func (s *Store) PointBefore(slot uint64) (ocommon.Point, bool, error) {
	var (
		point ocommon.Point
		found bool
	)
	err := s.view(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Reverse = true
		opts.Prefix = []byte{JournalTag}
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Seek(append([]byte{JournalTag},
			0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff))
		var oldest journalRecord
		for ; it.Valid(); it.Next() {
			v, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			rec, err := decodeRecord(v)
			if err != nil {
				return err
			}
			if rec.point.Slot < slot {
				break
			}
			oldest, found = rec, true
		}
		if !found {
			var err error
			point, found, err = stoppedBeforeRecord(txn)
			return err
		}
		if !oldest.hadTip || oldest.prevTip.Slot >= slot {
			return ErrRollbackBeyondJournal
		}
		floor, err := readLoadFloor(txn)
		if err != nil {
			return err
		}
		if oldest.prevTip.Slot+1 < floor {
			return ErrRollbackBeyondJournal
		}
		point = oldest.prevTip
		return nil
	})
	return point, found, err
}

// stoppedBeforeRecord returns the tip when state journal entries lie past
// it. A committed batch journals no row past its own tip, so those are the
// writes of a chunked batch that stopped among the reward block, row,
// account and reward record transactions it writes ahead of its first
// journal record. Their slots can lie below the failure mark, which takes
// the first change's or the tip's. A reward block fee adds to its row, so a
// batch applied again over them counts the fee twice. Rollback to the tip
// undoes every entry past it.
func stoppedBeforeRecord(txn *badger.Txn) (ocommon.Point, bool, error) {
	tip, hadTip, err := readTip(txn)
	if err != nil || !hadTip || tip.Slot == math.MaxUint64 {
		return ocommon.Point{}, false, err
	}
	opts := badger.DefaultIteratorOptions
	opts.Prefix = []byte{StateJournalTag}
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()
	it.Seek(slotKey(StateJournalTag, tip.Slot+1))
	return tip, it.Valid(), nil
}

// HasJournalPoint reports whether Rollback(point) restores a set that held
// exactly point: point is the current tip, or the tip before a journaled
// commit. A point that merely lies below the tip is not one, since Rollback
// would record it as the tip of a state the set never held.
func (s *Store) HasJournalPoint(point ocommon.Point) (bool, error) {
	has := false
	err := s.view(func(txn *badger.Txn) error {
		tip, ok, err := readTip(txn)
		if err != nil {
			return err
		}
		if ok && tip.Slot == point.Slot && bytes.Equal(tip.Hash, point.Hash) {
			has = true
			return nil
		}
		floor, err := readLoadFloor(txn)
		if err != nil {
			return err
		}
		if point.Slot+1 < floor {
			return nil
		}
		opts := badger.DefaultIteratorOptions
		opts.Reverse = true
		opts.Prefix = []byte{JournalTag}
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Seek(append([]byte{JournalTag},
			0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff))
		for ; it.Valid(); it.Next() {
			v, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			rec, err := decodeRecord(v)
			if err != nil {
				return err
			}
			if rec.hadTip && rec.prevTip.Slot == point.Slot &&
				rec.prevTip.Slot < rec.point.Slot &&
				bytes.Equal(rec.prevTip.Hash, point.Hash) {
				has = true
				return nil
			}
			if rec.point.Slot <= point.Slot {
				return nil
			}
		}
		return nil
	})
	return has, err
}

// JournalPoints returns, newest first, every earlier tip Rollback restores
// exactly: the tip before each journaled commit, down to the journal floor.
// The current tip is not included. A point that is the tip before several
// records appears once.
func (s *Store) JournalPoints() ([]ocommon.Point, error) {
	var points []ocommon.Point
	err := s.view(func(txn *badger.Txn) error {
		floor, err := readLoadFloor(txn)
		if err != nil {
			return err
		}
		opts := badger.DefaultIteratorOptions
		opts.Reverse = true
		opts.Prefix = []byte{JournalTag}
		it := txn.NewIterator(opts)
		defer it.Close()
		it.Seek(append([]byte{JournalTag},
			0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff))
		for ; it.Valid(); it.Next() {
			v, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			rec, err := decodeRecord(v)
			if err != nil {
				return err
			}
			if rec.continues() {
				continue
			}
			if !rec.hadTip || rec.prevTip.Slot >= rec.point.Slot ||
				rec.prevTip.Slot+1 < floor {
				break
			}
			if n := len(points); n > 0 &&
				points[n-1].Slot == rec.prevTip.Slot &&
				bytes.Equal(points[n-1].Hash, rec.prevTip.Hash) {
				continue
			}
			points = append(points, rec.prevTip)
		}
		return nil
	})
	return points, err
}

// JournalFloor returns the oldest tip a Rollback reaches: the tip before the
// oldest journaled commit. ok is false when the store holds no tip, and the
// floor is the tip itself when the journal is empty.
func (s *Store) JournalFloor() (point ocommon.Point, ok bool, err error) {
	err = s.view(func(txn *badger.Txn) error {
		tip, hasTip, err := readTip(txn)
		if err != nil || !hasTip {
			return err
		}
		ok = true
		point = tip
		floor, err := readLoadFloor(txn)
		if err != nil {
			return err
		}
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte{JournalTag}
		it := txn.NewIterator(opts)
		defer it.Close()
		// The oldest tip before a record whose state the state journal
		// still reaches; a record before the floor is not one.
		for it.Rewind(); it.Valid(); it.Next() {
			v, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			rec, err := decodeRecord(v)
			if err != nil {
				return err
			}
			// The first commit of a store has no tip before it; the
			// oldest point a rollback reaches is the tip before the
			// next record.
			if !rec.hadTip {
				continue
			}
			if rec.prevTip.Slot+1 >= floor {
				point = rec.prevTip
				return nil
			}
		}
		return nil
	})
	return point, ok, err
}

// Backup streams a consistent copy of the whole store to w. The copy is a
// Badger backup, so Restore loads it into an empty store.
func (s *Store) Backup(ctx context.Context, w io.Writer) error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.db.Backup(w, 0)
	return err
}

// Restore loads a Backup stream into the store, which must be empty.
func (s *Store) Restore(ctx context.Context, r io.Reader) error {
	return s.restore(ctx, r, 256)
}

func (s *Store) restore(ctx context.Context, r io.Reader, pending int) error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.generation.Store(new(byte))
	if err := s.db.Load(r, pending); err != nil {
		return err
	}
	// A backup written by a store without an index, or before it existed,
	// carries outputs with no index rows and no completion marker.
	if err := s.ensureAddressIndex(); err != nil {
		return err
	}
	return s.migrateLayout()
}

// backupBatchBytes is how much row data goes into one KVList of a checkpoint
// copy before it is written out.
const backupBatchBytes = 4 << 20

// BackupCheckpoint streams a copy of the store to w in the Badger backup
// format, as Backup does, but reads every row through one read transaction
// opened while no chunked batch or multi-transaction rollback is part written.
// The tip, the journal and the rows in the copy therefore all belong to one
// state the store held between two commits, and a commit that lands after the
// transaction is opened is not in it. Badger's own stream opens a transaction
// per worker after it is created, which would read the ranges at different
// times.
//
// It returns the tip of that same state.
//
// barrier, when set, is held from before the transaction is opened until it
// is, so the caller can hold off the commits of the store the set is kept
// beside.
func (s *Store) BackupCheckpoint(
	ctx context.Context,
	w io.Writer,
	barrier func(context.Context) (release func(), err error),
) (ocommon.Point, bool, error) {
	if s.snap != nil {
		return ocommon.Point{}, false, ErrSnapshotReadOnly
	}
	if err := ctx.Err(); err != nil {
		return ocommon.Point{}, false, err
	}
	release := func() {}
	if barrier != nil {
		r, err := barrier(ctx)
		if err != nil {
			return ocommon.Point{}, false, err
		}
		release = r
	}
	tip, hasTip, txn, err := s.fixCheckpointVersion()
	release()
	if err != nil {
		return ocommon.Point{}, false, err
	}
	defer txn.Discard()
	return tip, hasTip, writeBackup(ctx, txn, w, nil)
}

// fixCheckpointVersion opens the read transaction the copy is read through and
// reads the tip with it, while no chunked batch is part written.
func (s *Store) fixCheckpointVersion() (
	tip ocommon.Point,
	hasTip bool,
	txn *badger.Txn,
	err error,
) {
	s.gate.Lock()
	defer s.gate.Unlock()
	txn = s.db.NewTransaction(false)
	// The marks are read through the transaction the copy is read through, so
	// a mark set after this check cannot be missing from a copy it describes.
	if err = checkCheckpointable(txn); err != nil {
		txn.Discard()
		return ocommon.Point{}, false, nil, err
	}
	tip, hasTip, err = readTip(txn)
	if err != nil {
		txn.Discard()
		return ocommon.Point{}, false, nil, err
	}
	return tip, hasTip, txn, nil
}

// ErrNotCheckpointable reports a set whose state is not one worth restoring:
// it carries a failure mark, holds an interrupted ledger-state import or a
// rollback part done, or has an unfinished bootstrap.
var ErrNotCheckpointable = errors.New("badgerutxo: the set is not in a state a checkpoint can restore")

// checkCheckpointable returns ErrNotCheckpointable, saying which mark it found.
func checkCheckpointable(txn *badger.Txn) error {
	if err := checkBootstrapComplete(txn); err != nil {
		return err
	}
	if _, failed, err := readFailed(txn); err != nil {
		return err
	} else if failed {
		return fmt.Errorf("%w: it carries a failure mark", ErrNotCheckpointable)
	}
	for _, m := range []struct {
		key  []byte
		what string
	}{
		{importKey, "a ledger-state import is pending"},
		{rollbackPendingKey, "a rollback is pending"},
	} {
		_, err := txn.Get(m.key)
		if err == nil {
			return fmt.Errorf("%w: %s", ErrNotCheckpointable, m.what)
		}
		if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
	}
	return nil
}

// Checkpointable returns ErrNotCheckpointable when the set is in a state a
// checkpoint must not carry or be restored from.
func (s *Store) Checkpointable() error {
	return s.viewRaw(checkCheckpointable)
}

// writeBackup writes a stream for Store.Restore. Ordinary recovery must
// copy every live row and preserve the exact output CBOR.
func writeBackup(
	ctx context.Context,
	txn *badger.Txn,
	w io.Writer,
	projection *stakeProjection,
) error {
	it := txn.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()
	list := &pb.KVList{}
	size := 0
	flush := func() error {
		if len(list.GetKv()) == 0 {
			return nil
		}
		buf, err := proto.Marshal(list)
		if err != nil {
			return err
		}
		if err := binary.Write(w, binary.LittleEndian, uint64(len(buf))); err != nil {
			return err
		}
		if _, err := w.Write(buf); err != nil {
			return err
		}
		list = &pb.KVList{}
		size = 0
		return nil
	}
	for it.Rewind(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		item := it.Item()
		if projection != nil && projection.skip(item.Key()) {
			continue
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		version := item.Version()
		if projection != nil {
			// A continuation has no MVCC history. Local timestamps on
			// two otherwise identical verifiers need not agree.
			version = 1
			if item.Key()[0] == UTxOTag {
				val, err = projection.output(val)
				if err != nil {
					return err
				}
			}
		}
		list.Kv = append(list.Kv, &pb.KV{
			Key:       item.KeyCopy(nil),
			Value:     val,
			UserMeta:  []byte{item.UserMeta()},
			Version:   version,
			ExpiresAt: item.ExpiresAt(),
		})
		size += len(item.Key()) + len(val)
		if size >= backupBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

// Reset removes every row from the store, so Restore can load a backup into
// it. It keeps the store open.
func (s *Store) Reset() error {
	if s.snap != nil {
		return ErrSnapshotReadOnly
	}
	s.generation.Store(new(byte))
	return s.db.DropAll()
}
