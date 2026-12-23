//go:build dingo_extra_plugins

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

package gcs

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/plugin/blob/internal/reversekey"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/blockverify"
	"github.com/blinklabs-io/dingo/internal/test/storagetest"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func gcsTestBackendConfigured() bool {
	if os.Getenv("STORAGE_EMULATOR_HOST") != "" ||
		os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") != "" {
		return true
	}
	home := os.Getenv("HOME")
	if home == "" {
		return false
	}
	_, err := os.Stat(filepath.Join(
		home, ".config", "gcloud", "application_default_credentials.json",
	))
	return err == nil
}

func requireGCSTestBucket(t *testing.T) string {
	t.Helper()
	required := os.Getenv("DINGO_REQUIRE_GCS_TESTS") == "1"
	if !gcsTestBackendConfigured() {
		if required {
			t.Fatal("GCS validation is required but no backend is configured")
		}
		t.Skip("GCS backend not configured")
	}
	bucket := os.Getenv("DINGO_TEST_GCS_BUCKET")
	if bucket == "" {
		if required {
			t.Fatal(
				"GCS validation is required but DINGO_TEST_GCS_BUCKET is empty",
			)
		}
		t.Skip("DINGO_TEST_GCS_BUCKET is not set")
	}
	return bucket
}

func newTestGCSStore(t *testing.T) *BlobStoreGCS {
	t.Helper()
	prefix := fmt.Sprintf(
		"dingo-tests/%d/%d/",
		os.Getpid(),
		time.Now().UnixNano(),
	)
	store, err := NewWithOptions(
		WithBucket(requireGCSTestBucket(t)),
		WithPrefix(prefix),
		WithLogger(slog.New(slog.NewJSONHandler(io.Discard, nil))),
	)
	require.NoError(t, err)
	require.NoError(t, store.Start())
	t.Cleanup(func() { require.NoError(t, store.Stop()) })
	t.Cleanup(func() { require.NoError(t, cleanupTestGCSStore(store)) })
	return store
}

func cleanupTestGCSStore(store *BlobStoreGCS) error {
	txn := store.NewTransaction(true)
	defer txn.Rollback() //nolint:errcheck
	it := store.NewIterator(txn, types.BlobIteratorOptions{})
	if it == nil {
		return errors.New("GCS cleanup iterator is nil")
	}
	defer it.Close()
	for it.Valid() {
		item := it.Item()
		if item != nil {
			if err := store.Delete(txn, item.Key()); err != nil {
				return fmt.Errorf("delete GCS test object: %w", err)
			}
		}
		it.Next()
	}
	if err := it.Err(); err != nil {
		return fmt.Errorf("iterate GCS test objects: %w", err)
	}
	if err := txn.Commit(); err != nil {
		return fmt.Errorf("commit GCS test cleanup: %w", err)
	}
	return nil
}

func TestBlobStoreConformance(t *testing.T) {
	t.Parallel()
	storagetest.RunBlobStoreConformance(t, func(t *testing.T) blob.BlobStore {
		return newTestGCSStore(t)
	})
}

func TestBlobStoreResourceLifecycle(t *testing.T) {
	t.Parallel()
	bucket := requireGCSTestBucket(t)
	storagetest.AssertRepeatedLifecycleIsSafe(t, 5, func(t *testing.T) {
		prefix := fmt.Sprintf(
			"dingo-lifecycle/%d/%d/", os.Getpid(), time.Now().UnixNano(),
		)
		store, err := NewWithOptions(WithBucket(bucket), WithPrefix(prefix))
		require.NoError(t, err)
		require.NoError(t, store.Start())
		stopped := false
		defer func() {
			if stopped {
				return
			}
			cleanupErr := cleanupTestGCSStore(store)
			stopErr := store.Stop()
			require.NoError(t, errors.Join(cleanupErr, stopErr))
		}()

		txn := store.NewTransaction(true)
		require.NoError(t, store.Set(txn, []byte("key"), []byte("value")))
		require.NoError(t, txn.Commit())
		require.NoError(t, cleanupTestGCSStore(store))
		stopErr := store.Stop()
		stopped = true
		require.NoError(t, stopErr)
	})
}

// fakeCloser stands in for the real *storage.Writer, which needs a live GCS
// bucket (or credentials) to construct at all. joinCloseErr is tested against
// this controllable io.Closer instead of standing up real cloud storage.
type fakeCloser struct {
	err error
}

func (f *fakeCloser) Close() error {
	return f.err
}

// When the write already failed and the writer also fails to close, both
// errors matter: the close failure can be the only signal that the partial
// upload was never aborted cleanly. Neither may be dropped in favor of the
// other.
func TestJoinCloseErrJoinsOnCloseFailure(t *testing.T) {
	writeErr := errors.New("write failed")
	closeErr := errors.New("upload aborted")

	got := joinCloseErr(writeErr, &fakeCloser{err: closeErr})

	if !errors.Is(got, writeErr) {
		t.Fatalf("expected joined error to wrap the write error: %v", got)
	}
	if !errors.Is(got, closeErr) {
		t.Fatalf("expected joined error to wrap the close error: %v", got)
	}
}

// A clean close must not manufacture a joined error out of nothing -- the
// caller's original write error should come back unwrapped.
func TestJoinCloseErrReturnsOriginalOnCloseSuccess(t *testing.T) {
	writeErr := errors.New("write failed")

	got := joinCloseErr(writeErr, &fakeCloser{err: nil})

	if got != writeErr {
		t.Fatalf("expected original error identity, got: %v", got)
	}
}

// A block staged but not yet committed is reported as not found rather than
// signed into a URL that would 404. The staging check runs before any request.
func TestBlobStoreGetBlockURLRejectsStagedUncommittedBlock(t *testing.T) {
	t.Parallel()
	store, _ := storeOnFakeCloud(t)
	slot := uint64(600)
	hash := []byte("block-url-staged")

	txn := store.NewTransaction(true)
	defer func() { require.NoError(t, txn.Rollback()) }()
	require.NoError(t, store.SetBlock(
		txn, slot, hash, []byte{0x82, 0x03, 0x04}, 2, 0, 8, nil,
	))

	_, _, err := store.GetBlockURL(
		t.Context(),
		txn,
		ocommon.Point{Slot: slot, Hash: hash},
	)
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound)
}

// TestGetBlockVerifiesContent proves GetBlock re-derives the block's hash
// from the returned bytes rather than trusting the (slot, hash) key alone:
// a genuine block round-trips, but content stored under a hash it does not
// actually hash to -- as a corrupted object, an eventual-consistency stale
// read, or a misdirected request could produce -- is rejected instead of
// being handed back to the caller as though it were the requested block.
func TestGetBlockVerifiesContent(t *testing.T) {
	blocks, err := fixtures.GenerateConwayChain(
		1, lcommon.Blake2b256{}, 1000, 10, 2,
	)
	require.NoError(t, err)
	require.Len(t, blocks, 2)
	realBlock, otherBlock := blocks[0], blocks[1]

	store, err := NewWithOptions()
	require.NoError(t, err)
	store.client = new(storage.Client)
	store.bucket = new(storage.BucketHandle)

	t.Run("genuine content round-trips", func(t *testing.T) {
		hash := realBlock.Hash()
		txn := store.NewTransaction(true)
		require.NoError(t, store.SetBlock(
			txn, 1000, hash[:], realBlock.Cbor(),
			1, uint(gledger.BlockTypeConway), 1, nil,
		))

		gotCbor, meta, err := store.GetBlock(txn, 1000, hash[:])
		require.NoError(t, err)
		require.Equal(t, realBlock.Cbor(), gotCbor)
		require.Equal(t, uint(gledger.BlockTypeConway), meta.Type)
	})

	t.Run("content for the wrong block is rejected", func(t *testing.T) {
		requestedHash := realBlock.Hash()
		txn := store.NewTransaction(true)
		// Stage otherBlock's bytes under realBlock's key, simulating a
		// remote store handing back the wrong object for the key.
		require.NoError(t, store.SetBlock(
			txn, 1010, requestedHash[:], otherBlock.Cbor(),
			2, uint(gledger.BlockTypeConway), 1, nil,
		))

		_, _, err := store.GetBlock(txn, 1010, requestedHash[:])
		require.ErrorIs(t, err, blockverify.ErrHashMismatch)
	})

	t.Run("synthetic ID=0 entries skip verification", func(t *testing.T) {
		// Mirrors Database.SetGenesisCbor: genesis UTxO CBOR and Leios
		// endorser-block manifests share this same bp/bp..._metadata key
		// layout with ID=0, but are not decodable ledger blocks, so
		// GetBlock must not attempt to verify them.
		notABlock := []byte("genesis UTxO CBOR, not a block")
		key := []byte("synthetic-key-hash")
		txn := store.NewTransaction(true)
		require.NoError(t, store.SetBlock(
			txn, 2000, key, notABlock,
			0, 0, 0, nil,
		))

		gotCbor, meta, err := store.GetBlock(txn, 2000, key)
		require.NoError(t, err)
		require.Equal(t, notABlock, gotCbor)
		require.Equal(t, uint64(0), meta.ID)
	})

	t.Run("ID=0 with a nonzero type is still verified", func(t *testing.T) {
		// Only the exact (ID, Type) == (0, 0) synthetic marker skips
		// verification. A real chain block never has both zero, so this
		// proves an ID==0 row with a nonzero type -- however it got that
		// way -- still gets its content checked rather than silently
		// passing through as though it were a synthetic entry.
		requestedHash := realBlock.Hash()
		txn := store.NewTransaction(true)
		require.NoError(t, store.SetBlock(
			txn, 3000, requestedHash[:], otherBlock.Cbor(),
			0, uint(gledger.BlockTypeConway), 1, nil,
		))

		_, _, err := store.GetBlock(txn, 3000, requestedHash[:])
		require.ErrorIs(t, err, blockverify.ErrHashMismatch)
	})
}

// TestStreamIteratorDefersListing pins that neither Rewind nor Seek contacts
// GCS. NewIterator rewinds the iterator it returns and every caller in
// database/ seeks straight afterwards, so a rewind that listed eagerly fetched
// a page from the head of the prefix and threw it away. database's block
// iterator reopens the iterator every batch of block keys, so it paid one such
// page per batch.
//
// A nil bucket is the proof: reaching GCS through it panics, so returning from
// Rewind and Seek is evidence that no listing was opened.
func TestStreamIteratorDefersListing(t *testing.T) {
	store := &BlobStoreGCS{}
	it := &gcsStreamIterator{
		store:  store,
		prefix: []byte(types.BlockBlobKeyPrefix),
	}

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Rewind opened a listing: %v", r)
			}
		}()
		it.Rewind()
	}()
	if it.iter != nil {
		t.Fatal("Rewind opened a listing")
	}

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Seek opened a listing: %v", r)
			}
		}()
		it.Seek([]byte("bp-somewhere"))
	}()
	if it.iter != nil {
		t.Fatal("Seek opened a listing")
	}
	if it.err != nil {
		t.Fatalf("Seek: %v", it.err)
	}
}

// TestStreamIteratorCloseStopsListing pins that a closed iterator stays closed.
// The listing is deferred to the first read, so Valid, Err, and Next after
// Close must not open one. A nil bucket panics if they do.
func TestStreamIteratorCloseStopsListing(t *testing.T) {
	store := &BlobStoreGCS{}
	it := &gcsStreamIterator{
		store:  store,
		prefix: []byte(types.BlockBlobKeyPrefix),
	}
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Rewind opened a listing: %v", r)
			}
		}()
		it.Rewind()
	}()
	it.Close()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("reading a closed iterator opened a listing: %v", r)
		}
	}()
	if it.Valid() {
		t.Fatal("closed iterator reports a valid position")
	}
	if err := it.Err(); err != nil {
		t.Fatalf("closed iterator: %v", err)
	}
	it.Next()
}

func TestStreamIteratorSeekAfterCloseRearmsListing(t *testing.T) {
	it := &gcsStreamIterator{}
	it.Close()
	it.Seek([]byte("bp-resume"))
	if it.closed || it.started || string(it.pendingStart) != "bp-resume" {
		t.Fatalf("Seek after Close did not rearm listing: %+v", it)
	}
}

func TestReadBlobObjectWithLimit(t *testing.T) {
	data, err := readBlobObjectWithLimit(strings.NewReader("123"), 3)
	if err != nil || string(data) != "123" {
		t.Fatalf("read within limit = %q, %v", data, err)
	}
	if _, err := readBlobObjectWithLimit(strings.NewReader("1234"), 3); err == nil {
		t.Fatal("oversized object should be rejected")
	}
}

func TestReverseIteratorPropagatesSpoolCorruption(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "reverse-")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := reversekey.Write(file, "a"); err != nil {
		t.Fatal(err)
	}
	// The trailer still declares one byte, but the prefix declares two.
	if _, err := file.WriteAt([]byte{0, 0, 0, 2}, 0); err != nil {
		t.Fatal(err)
	}
	it := &gcsReverseIterator{keys: reversekey.New(file)}
	it.Rewind()
	if it.Err() == nil || it.Valid() || it.Item() != nil {
		t.Fatalf(
			"corrupted spool iterator: valid=%v err=%v",
			it.Valid(),
			it.Err(),
		)
	}
}

// resolveKey is the single read path shared by Get and every typed getter. A
// value staged by this transaction has to win over the bucket, otherwise a
// read-after-write inside one transaction returns pre-transaction state and the
// plugin diverges from badger. The bucket is never consulted for a staged key,
// so a nil client is proof the read was served from the staging map.
func TestResolveKeyServesStagedWrite(t *testing.T) {
	store := &BlobStoreGCS{}
	txn := &gcsTxn{store: store, pending: make(map[string]gcsPendingChange)}
	txn.stageSet([]byte("key"), []byte("staged"))

	value, err := store.resolveKey(context.Background(), txn, []byte("key"))
	if err != nil {
		t.Fatalf("resolveKey on a staged write: %v", err)
	}
	if string(value) != "staged" {
		t.Fatalf("resolveKey = %q, want %q", value, "staged")
	}
}

// A staged delete has to read as missing for the rest of the transaction.
func TestResolveKeyReportsStagedDeleteAsMissing(t *testing.T) {
	store := &BlobStoreGCS{}
	txn := &gcsTxn{store: store, pending: make(map[string]gcsPendingChange)}
	txn.stageDelete([]byte("key"))

	_, err := store.resolveKey(context.Background(), txn, []byte("key"))
	if !errors.Is(err, types.ErrBlobKeyNotFound) {
		t.Fatalf(
			"resolveKey on a staged delete = %v, want ErrBlobKeyNotFound",
			err,
		)
	}
}

// Iterators must not list a key this transaction has staged for deletion: the
// value path resolves staged changes, so listing it would surface a key whose
// value immediately reads back as missing.
func TestStagedDeletedFiltersIteratorKeys(t *testing.T) {
	store := &BlobStoreGCS{}
	txn := &gcsTxn{store: store, pending: make(map[string]gcsPendingChange)}
	txn.stageDelete([]byte("gone"))
	txn.stageSet([]byte("kept"), []byte("value"))

	if !stagedDeleted(txn, "gone") {
		t.Fatal("a staged delete should be filtered from listings")
	}
	if stagedDeleted(txn, "kept") {
		t.Fatal("a staged write must not be filtered from listings")
	}
	if stagedDeleted(txn, "untouched") {
		t.Fatal("an unstaged key must not be filtered from listings")
	}

	// A finished transaction has no staged state to honor, and a foreign txn
	// type must not panic the iterator.
	txn.finished = true
	if stagedDeleted(txn, "gone") {
		t.Fatal("a finished transaction should not filter listings")
	}
	if stagedDeleted(nil, "gone") {
		t.Fatal("a nil transaction should not filter listings")
	}
}

// A zero-length write is a real value, not a deletion. Collapsing the two would
// make Set of an empty blob read back as ErrBlobKeyNotFound until commit.
func TestResolveKeyServesStagedEmptyValue(t *testing.T) {
	st := &BlobStoreGCS{}
	txn := &gcsTxn{store: st, pending: make(map[string]gcsPendingChange)}
	txn.stageSet([]byte("key"), []byte{})

	change, staged := txn.pending["key"]
	if !staged || change.deleted {
		t.Fatalf(
			"empty write should be staged and not deleted, got deleted=%v staged=%v",
			change.deleted,
			staged,
		)
	}
	got, err := st.resolveKey(context.Background(), txn, []byte("key"))
	if err != nil {
		t.Fatalf("resolveKey on a staged empty value: %v", err)
	}
	if got == nil || len(got) != 0 {
		t.Fatalf("resolveKey = %v, want an empty non-nil slice", got)
	}

	// Iterators must still list it: it is a write, not a delete.
	if stagedDeleted(txn, "key") {
		t.Fatal("a staged empty value must not be filtered from listings")
	}
}

// RollbackIsNoop must report false now that mutations are staged and applied
// only in Commit: Rollback discards the staged work without issuing any GCS
// request. It reported true when Set/Delete wrote through immediately, and
// database/lifecycle/blob_bulk_delete.go reads this flag to decide whether a
// failed batch's deletes are permanent — reporting true made a truncate count
// blocks it never removed.
func TestRollbackIsNoopReportsFalse(t *testing.T) {
	txn := &gcsTxn{pending: make(map[string]gcsPendingChange)}
	if txn.RollbackIsNoop() {
		t.Fatal(
			"staged transactions are reversible: Rollback issues no requests",
		)
	}

	// Rollback really does discard staged work rather than applying it.
	txn.stageSet([]byte("key"), []byte("value"))
	if err := txn.Rollback(); err != nil {
		t.Fatal(err)
	}
	if txn.pending != nil {
		t.Fatal("rollback should discard pending changes")
	}
}

func TestObjectPrefixScopesKeysToDataDirNamespace(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	namespace := "0123456789abcdef0123456789abcdef"
	require.NoError(t, blob.WriteNamespace(dataDir, namespace))
	prefix, err := objectPrefix(dataDir)
	require.NoError(t, err)
	require.Equal(t, ".dingo-namespaces/"+namespace+"/", prefix)

	store, err := NewWithOptions(WithPrefix(prefix))
	require.NoError(t, err)
	key := []byte("key")
	objectKey := store.fullKey(string(key))
	require.Equal(t, prefix+hex.EncodeToString(key), objectKey)
	decoded, err := store.externalKey(objectKey)
	require.NoError(t, err)
	require.Equal(t, string(key), decoded)
}

func TestNewWithOptionsRejectsPrefixWithoutTrailingSlash(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"foo", "foo/bar"} {
		store, err := NewWithOptions(WithPrefix(prefix))
		require.ErrorContains(t, err, `must end in "/"`)
		require.ErrorContains(t, err, "after renaming any objects")
		require.ErrorContains(t, err, prefix+"/")
		require.Nil(t, store)
	}
	for _, prefix := range []string{"", "foo/"} {
		_, err := NewWithOptions(WithPrefix(prefix))
		require.NoError(t, err)
	}
}

func TestExternalKeyRejectsUppercaseHex(t *testing.T) {
	t.Parallel()
	store, err := NewWithOptions(WithPrefix("foo/"))
	require.NoError(t, err)
	lower := hex.EncodeToString([]byte("upper-key"))
	key, err := store.externalKey("foo/" + lower)
	require.NoError(t, err)
	require.Equal(t, "upper-key", key)
	_, err = store.externalKey("foo/" + strings.ToUpper(lower))
	require.Error(t, err)
	require.False(t, store.isImmutableObject(
		"foo/" + strings.ToUpper(
			hex.EncodeToString([]byte(immutableObjectPrefix+"chunk")),
		),
	))
}

func TestLegacyPrefixExcludesNamespacedObjects(t *testing.T) {
	t.Parallel()
	store, err := NewWithOptions()
	require.NoError(t, err)
	require.True(t, store.isNamespacedObject(
		".dingo-namespaces/0123456789abcdef0123456789abcdef/00",
	))
	require.False(t, store.isNamespacedObject("00"))
	store.prefix = "configured/"
	require.False(t, store.isNamespacedObject(
		".dingo-namespaces/0123456789abcdef0123456789abcdef/00",
	))
}

func TestTombstoneBlockRetainsMetadata(t *testing.T) {
	store, err := NewWithOptions()
	require.NoError(t, err)
	store.client = new(storage.Client)
	store.bucket = new(storage.BucketHandle)
	txn := store.NewTransaction(true)
	slot := uint64(42)
	hash := []byte("gcs-tombstone-metadata")

	require.NoError(t, store.SetBlock(
		txn, slot, hash, []byte{0x80}, 7, 1, 6, nil,
	))
	require.NoError(t, store.TombstoneBlock(txn, slot, hash))

	_, metadata, err := store.GetBlock(txn, slot, hash)
	require.ErrorIs(t, err, types.ErrHistoryExpired)
	require.Equal(t, uint64(7), metadata.ID)
}

func TestExternalKeyRejectsEmptyKeyAfterPrefix(t *testing.T) {
	t.Parallel()
	store, err := NewWithOptions(WithPrefix("foo/"))
	require.NoError(t, err)
	_, err = store.externalKey("foo/")
	require.ErrorContains(t, err, "empty")
}
