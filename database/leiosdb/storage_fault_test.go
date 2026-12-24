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

package leiosdb

import (
	"bytes"
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

func openStorageTestStore(t *testing.T, dir string) *BadgerStore {
	t.Helper()
	store, err := Open(Options{
		DataDir:          dir,
		ValueLogFileSize: 16 << 20,
		MemTableSize:     8 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func storageTestRef(slot uint64, fill byte) Ref {
	return Ref{Slot: slot, Hash: bytes.Repeat([]byte{fill}, 32)}
}

func storageTestContent(t *testing.T) Content {
	t.Helper()
	encoded, err := cbor.Encode([]byte("tx"))
	require.NoError(t, err)
	return Content{
		Manifest: []byte("manifest-a"),
		Txs:      []cbor.RawMessage{encoded},
	}
}

var errStorageInterrupted = errors.New("interrupted Leios blob operation")

// interruptedBlobStore leaves completed writes in real Badger transactions.
// It rolls back the selected commit or loses the response to a durable sync.
type interruptedBlobStore struct {
	blob.BlobStore
	commitsBeforeFailure int
	failAfterSync        bool
}

type interruptedBlobTxn struct {
	types.Txn
	store *interruptedBlobStore
}

func (t interruptedBlobTxn) Commit() error {
	t.store.commitsBeforeFailure--
	if t.store.commitsBeforeFailure == 0 {
		return errors.Join(errStorageInterrupted, t.Txn.Rollback())
	}
	return t.Txn.Commit()
}

func (s *interruptedBlobStore) NewTransaction(write bool) types.Txn {
	txn := s.BlobStore.NewTransaction(write)
	if write && s.commitsBeforeFailure > 0 {
		return interruptedBlobTxn{Txn: txn, store: s}
	}
	return txn
}

func underlyingStorageTestTxn(txn types.Txn) types.Txn {
	if wrapped, ok := txn.(interruptedBlobTxn); ok {
		return wrapped.Txn
	}
	return txn
}

func (s *interruptedBlobStore) Get(txn types.Txn, key []byte) ([]byte, error) {
	return s.BlobStore.Get(underlyingStorageTestTxn(txn), key)
}

func (s *interruptedBlobStore) Set(txn types.Txn, key, value []byte) error {
	return s.BlobStore.Set(underlyingStorageTestTxn(txn), key, value)
}

func (s *interruptedBlobStore) Delete(txn types.Txn, key []byte) error {
	return s.BlobStore.Delete(underlyingStorageTestTxn(txn), key)
}

func (s *interruptedBlobStore) Sync() error {
	if err := s.BlobStore.Sync(); err != nil {
		return err
	}
	if s.failAfterSync {
		return errStorageInterrupted
	}
	return nil
}

func storageTestRecordExists(t *testing.T, store *BadgerStore, key []byte) bool {
	t.Helper()
	var exists bool
	require.NoError(t, store.view(func(txn types.Txn) error {
		var err error
		exists, err = store.has(txn, key)
		return err
	}))
	return exists
}

func TestStoreRecoversInterruptedPin(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		legacy     bool
		failCommit int
		synced     bool
		copied     int
	}{
		{name: "stable payload before pin", failCommit: 1},
		{name: "after one legacy copy", legacy: true, failCommit: 2, copied: 1},
		{name: "after all legacy copies", legacy: true, failCommit: 4, copied: 3},
		{name: "after pin record is durable", legacy: true, synced: true, copied: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			store := openStorageTestStore(t, dir)
			ref, cert := storageTestRef(10, 1), storageTestRef(11, 9)
			full := storageTestContent(t)
			closure := []byte("certified closure")
			kinds := []byte{kindManifest, kindTxs, kindClosure}
			if tc.legacy {
				txs, err := cbor.Encode(full.Txs)
				require.NoError(t, err)
				require.NoError(t, store.commit(func(txn types.Txn) error {
					for i, value := range [][]byte{full.Manifest, txs, closure} {
						if err := store.bs.Set(
							txn, recordKey(partVolatile, ref, kinds[i]), value,
						); err != nil {
							return err
						}
					}
					return nil
				}))
			} else {
				require.NoError(t, store.PutVolatile(ref, full))
				require.NoError(t, store.PutClosure(ref, closure))
			}
			store.bs = &interruptedBlobStore{
				BlobStore:            store.bs,
				commitsBeforeFailure: tc.failCommit,
				failAfterSync:        tc.synced,
			}
			_, err := store.Pin(ref, cert)
			require.ErrorIs(t, err, errStorageInterrupted)
			require.NoError(t, store.Close())

			store = openStorageTestStore(t, dir)
			pinned, err := store.IsPinned(ref)
			require.NoError(t, err)
			require.Equal(t, tc.synced, pinned)
			for i, kind := range kinds {
				require.Equal(t, i < tc.copied, storageTestRecordExists(
					t, store, recordKey(partImmutable, ref, kind),
				), "immutable record %c", kind)
				if tc.legacy {
					require.Equal(t, !tc.synced, storageTestRecordExists(
						t, store, recordKey(partVolatile, ref, kind),
					), "volatile record %c", kind)
				}
			}
			got, err := store.Get(ref)
			require.NoError(t, err)
			require.Equal(t, full, got)
			backing, err := store.GetClosure(ref)
			require.NoError(t, err)
			require.Equal(t, closure, backing)

			res, err := store.Pin(ref, cert)
			require.NoError(t, err)
			require.Equal(t, tc.synced, res.AlreadyPinned)
			require.False(t, res.ContentPending)
			got, err = store.Get(ref)
			require.NoError(t, err)
			require.Equal(t, full, got)
			backing, err = store.GetClosure(ref)
			require.NoError(t, err)
			require.Equal(t, closure, backing)
		})
	}
}

func TestStoreRecoversInterruptedGarbageCollect(t *testing.T) {
	t.Parallel()
	const keysPerBlock = 3
	const blocksPerBatch = gcBatchKeys / keysPerBlock
	for _, tc := range []struct {
		name       string
		blocks     int
		failCommit int
		removed    int
	}{
		{name: "before watermark", blocks: 1, failCommit: 1},
		{name: "after watermark", blocks: 1, failCommit: 2},
		{name: "after one delete batch", blocks: blocksPerBatch + 2, failCommit: 3, removed: blocksPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			store := openStorageTestStore(t, dir)
			full := storageTestContent(t)
			refs := make([]Ref, tc.blocks)
			for i := range refs {
				refs[i] = storageTestRef(uint64(i+5), 1)
				require.NoError(t, store.PutVolatile(refs[i], full))
			}
			before := refs[len(refs)-1].Slot + 1
			store.bs = &interruptedBlobStore{
				BlobStore:            store.bs,
				commitsBeforeFailure: tc.failCommit,
			}
			deleted, err := store.GarbageCollect(t.Context(), before)
			require.ErrorIs(t, err, errStorageInterrupted)
			require.Equal(t, tc.removed*keysPerBlock, deleted)
			require.NoError(t, store.Close())

			store = openStorageTestStore(t, dir)
			wm, err := store.Watermarks()
			require.NoError(t, err)
			for i, ref := range refs {
				got, err := store.Get(ref)
				if i < tc.removed {
					require.ErrorIs(t, err, ErrNotFound)
				} else {
					require.NoError(t, err)
					require.Equal(t, full, got)
				}
			}
			retry := uint64(1)
			if tc.failCommit == 1 {
				require.Zero(t, wm.GCBefore)
				deleted, err = store.GarbageCollect(t.Context(), retry)
				require.NoError(t, err)
				require.Zero(t, deleted)
				retry = before
			} else {
				require.Equal(t, before, wm.GCBefore)
				require.ErrorIs(t, store.PutVolatile(refs[0], full), ErrBehindImmutableTip)
			}
			deleted, err = store.GarbageCollect(t.Context(), retry)
			require.NoError(t, err)
			require.Equal(t, (tc.blocks-tc.removed)*keysPerBlock, deleted)
			for _, ref := range refs {
				_, err := store.Get(ref)
				require.ErrorIs(t, err, ErrNotFound)
			}
		})
	}
}

// syncCountingStore wraps a blob store to count the flushes a caller asks for.
type syncCountingStore struct {
	blob.BlobStore
	syncs      int64
	valueBytes int64
}

func (s *syncCountingStore) Sync() error {
	s.syncs++
	return s.BlobStore.Sync()
}

func (s *syncCountingStore) Set(
	txn types.Txn,
	key []byte,
	value []byte,
) error {
	s.valueBytes += int64(len(value))
	return s.BlobStore.Set(txn, key, value)
}

func TestStoreFlushesWritesCrossStoreCommitsDependOn(t *testing.T) {
	t.Parallel()
	s := openStorageTestStore(t, "")
	counting := &syncCountingStore{BlobStore: s.bs}
	s.bs = counting
	ref, cert := storageTestRef(10, 1), storageTestRef(11, 9)

	require.NoError(t, s.PutVolatile(ref, storageTestContent(t)))
	require.Equal(t, int64(1), counting.syncs, "PutVolatile")
	require.NoError(t, s.PutClosure(ref, []byte("closure")))
	require.Equal(t, int64(2), counting.syncs, "PutClosure")
	_, err := s.Pin(ref, cert)
	require.NoError(t, err)
	require.Equal(
		t,
		int64(3),
		counting.syncs,
		"one flush for the whole pin, not one per copied record",
	)
	require.NoError(t, s.SetMigrationState(MigrationCopied))
	require.Equal(t, int64(4), counting.syncs, "SetMigrationState")
}

func TestStorePinDoesNotRewriteStablePayload(t *testing.T) {
	t.Parallel()
	s := openStorageTestStore(t, "")
	counting := &syncCountingStore{BlobStore: s.bs}
	s.bs = counting
	ref := storageTestRef(10, 1)
	large, err := cbor.Encode(bytes.Repeat([]byte{0x42}, 512))
	require.NoError(t, err)
	require.NoError(t, s.PutVolatile(ref, Content{
		Manifest: bytes.Repeat([]byte{0x24}, 512),
		Txs:      []cbor.RawMessage{large},
	}))
	counting.valueBytes = 0

	res, err := s.Pin(ref, storageTestRef(11, 9))
	require.NoError(t, err)
	require.False(t, res.ContentPending)
	require.Less(t, counting.valueBytes, int64(128))
}

func TestStoreTransactionBackingReusesTransactionRecord(t *testing.T) {
	t.Parallel()
	s := openStorageTestStore(t, "")
	counting := &syncCountingStore{BlobStore: s.bs}
	s.bs = counting
	ref := storageTestRef(10, 1)
	raw, err := cbor.Encode(bytes.Repeat([]byte{0x42}, 512))
	require.NoError(t, err)
	content := Content{
		Manifest: []byte("manifest"),
		Txs:      []cbor.RawMessage{raw},
	}
	require.NoError(t, s.PutVolatile(ref, content))
	backing, err := cbor.Encode(content.Txs)
	require.NoError(t, err)
	counting.valueBytes = 0

	require.NoError(t, s.PutTransactionBacking(ref, backing))
	require.Less(t, counting.valueBytes, int64(len(backing)))
	got, err := s.GetClosure(ref)
	require.NoError(t, err)
	require.Equal(t, backing, got)
}
