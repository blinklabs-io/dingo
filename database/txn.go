// Copyright 2025 Blink Labs Software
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

package database

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	rtrace "runtime/trace"
	"sync"
	"sync/atomic"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/tracing"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

// PartialCommitError is returned when blob commits but metadata fails.
// This indicates the database is in an inconsistent state requiring recovery.
type PartialCommitError struct {
	MetadataErr error // The underlying metadata commit error
}

func (e PartialCommitError) Error() string {
	return fmt.Sprintf("partial commit: metadata failed: %v", e.MetadataErr)
}

func (e PartialCommitError) Unwrap() error {
	return e.MetadataErr
}

// Is allows errors.Is(err, types.ErrPartialCommit) to match this error.
func (e PartialCommitError) Is(target error) bool {
	return target == types.ErrPartialCommit
}

// Txn is a wrapper that coordinates both metadata and blob transactions.
// Metadata and blob are first-class siblings, not nested.
type Txn struct {
	db *Database
	// traceCtx joins the commit's runtime/trace region to the trace task the
	// transaction began under; it is never used for cancellation. Nil on
	// transactions built without a context, which record no commit region.
	traceCtx context.Context
	// cancelCtx is the caller's context on a transaction opened where no
	// metadata store exists. A metadata transaction observes cancellation
	// through its SQL connection; a blob-only transaction has nothing to
	// observe it, so Do checks cancelCtx before running its function.
	cancelCtx context.Context
	// staged marks a NewStagedTxn transaction: what it commits is staged by
	// its callers for another store, so having no store of its own to commit
	// is not a failure.
	staged       bool
	blobTxn      types.Txn
	metadataTxn  types.Txn
	writeContext *txnContext
	// blobStore is the blob store this transaction opened blobTxn on, and
	// the store every blob operation inside the transaction must use. It
	// is set once at construction and never cleared, so it stays readable
	// (and correct) even after the transaction is finished. blobPin is the
	// pin that keeps that store from being drained out from under the
	// transaction; it is guarded by lock and cleared by
	// releaseBlobPinLocked. See blob_store.go.
	blobStore blob.BlobStore
	blobPin   *blobStoreRef
	// sharedBlob marks a Txn built by withMetadataForRecovery, whose
	// blobTxn/blobStore are borrowed from another Txn rather than opened
	// (and pinned) here. rollback must not tear down a handle it doesn't
	// own -- see withMetadataForRecovery.
	sharedBlob bool
	// sharedMetadata is sharedBlob's mirror image, for a Txn built by
	// withBlobForRecovery: metadataTxn is borrowed from another Txn rather
	// than opened here. Commit/rollback must not act on a metadata handle
	// they don't own -- see withBlobForRecovery.
	sharedMetadata bool
	lock           sync.Mutex
	finished       bool
	committed      atomic.Bool
	readWrite      bool
	// tip is the ledger tip this transaction set, tipValue its stored form;
	// see Database.SetTip. tipMu guards them and tipRevert.
	tipMu     sync.Mutex
	tip       ochainsync.Tip
	tipValue  string
	tipStaged bool
	// tipRevert is set by a metadata revert (Database.TruncateAfterSlot)
	// for the tip it stages; its commit removes the pending-revert mark.
	tipRevert   bool
	afterCommit []func()
	dispatching bool
	// separatelyCommittedBlocks lets blob reads bypass this transaction's stale
	// snapshot; it is guarded by lock.
	separatelyCommittedBlocks map[blockKey]struct{}
	// separatelyCommittedOffsets holds the blob keys of transaction and UTxO
	// offsets committed outside this transaction (PersistTransactionOffsets).
	// Reads of those keys use a fresh snapshot: this transaction's own
	// predates the commit, and reading a key through it would also put the key
	// in its conflict read set, failing its commit. Guarded by lock.
	separatelyCommittedOffsets map[string]struct{}
	// readSnapshotAdmissionHeld keeps one coordinated snapshot slot for this
	// transaction's lifetime. Releasing only after the read transaction ends
	// caps established snapshots as well as callers waiting to construct one.
	readSnapshotAdmissionHeld bool

	// onFinish holds the callbacks registered through OnFinish, and
	// onFinishArmed reports whether any were ever registered so the terminal
	// paths can skip the drain -- and its lock acquisition -- entirely for the
	// overwhelming majority of transactions that register none. onFinish is
	// guarded by lock; onFinishArmed is read without it.
	onFinish      []func()
	onFinishArmed atomic.Bool

	blockInventoryClaimMu sync.Mutex
	blockInventoryClaimed bool
	blockInventoryAdded   map[string]uint64

	// barrierHeld records whether this Txn holds the shared side of
	// db.commitBarrier (see acquireCommitBarrier). Guarded by lock.
	barrierHeld bool

	// transitionEpochSampled and transitionEpoch record
	// db.destructiveTransitionEpoch as a coordinated read snapshot fixed its
	// views. Written once during construction, before the Txn is shared.
	transitionEpochSampled bool
	transitionEpoch        uint64
}

// ErrDestructiveTransition reports that a destructive transition, a primary
// chain rollback, began or finished while a read snapshot was open.
var ErrDestructiveTransition = errors.New(
	"chain rolled back while a read snapshot was open",
)

// CheckNoDestructiveTransition returns ErrDestructiveTransition if a
// destructive transition began or finished since this read snapshot fixed its
// views, and nil otherwise or for a Txn that is not a coordinated read
// snapshot.
//
// The snapshot pins its metadata view, but a block store without snapshot
// reads (S3, GCS) serves each read from the live store, so a rollback
// committed between two reads of one request leaves the request with rows of
// two chains. Reads that depend on one another's chain state call this after
// the last of them, and discard what they read on error. The epoch is sampled
// under the barrier that keeps transitions out of snapshot construction, so
// any change since then is a transition that overlapped the reads.
func (t *Txn) CheckNoDestructiveTransition() error {
	if !t.transitionEpochSampled {
		return nil
	}
	if t.db.destructiveTransitionEpoch.Load() != t.transitionEpoch {
		return ErrDestructiveTransition
	}
	return nil
}

type blockMutationMode uint8

const (
	blockMutationNone blockMutationMode = iota
	blockMutationSerialized
)

// cancellableMutex is a context-aware capacity-one gate. Its zero value is
// ready for use, matching sync.Mutex, while TryLock preserves the legacy
// caller-supplied transaction path that must never wait after backend handles
// are already open.
type cancellableMutex struct {
	once  sync.Once
	token chan struct{}
}

func (m *cancellableMutex) init() {
	m.once.Do(func() {
		m.token = make(chan struct{}, 1)
		m.token <- struct{}{}
	})
}

func (m *cancellableMutex) LockContext(ctx context.Context) error {
	m.init()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.token:
		if err := ctx.Err(); err != nil {
			m.Unlock()
			return err
		}
		return nil
	}
}

func (m *cancellableMutex) Lock() {
	m.init()
	<-m.token
}

func (m *cancellableMutex) TryLock() bool {
	m.init()
	select {
	case <-m.token:
		return true
	default:
		return false
	}
}

func (m *cancellableMutex) Unlock() {
	m.init()
	select {
	case m.token <- struct{}{}:
	default:
		panic("cancellableMutex: unlock of unlocked mutex")
	}
}

func (t *Txn) holdBlockInventory() error {
	t.blockInventoryClaimMu.Lock()
	defer t.blockInventoryClaimMu.Unlock()
	if t.blockInventoryClaimed {
		return nil
	}
	if t.db == nil {
		return types.ErrNoStoreAvailable
	}
	// A caller-supplied transaction has already opened its backend handles.
	// Waiting here can deadlock with a serialized block transaction that holds
	// the inventory lock while waiting for a metadata writer held by this
	// transaction. Production mutation paths acquire the lock before opening
	// their backend transaction; legacy callers may claim it only when it is
	// immediately available.
	if !t.db.blockInventoryMu.TryLock() {
		return errors.New("block inventory mutation is busy")
	}
	t.lock.Lock()
	finished := t.finished
	if !finished {
		t.blockInventoryClaimed = true
	}
	t.lock.Unlock()
	if finished {
		t.db.blockInventoryMu.Unlock()
		return errors.New("transaction is already finished")
	}
	t.OnFinish(func() {
		t.db.blockInventoryMu.Unlock()
	})
	return nil
}

// acquireCommitBarrier holds the shared (read) side of db.commitBarrier
// for the lifetime of a coordinated read-write Txn, from construction
// through Commit/Rollback/Release, so Database.PauseCommits (taken by
// database/lifecycle.Snapshot around its backups) waits for every such
// transaction to finish and starts none until it resumes; on a database
// with no metadata store the hold is all that keeps a snapshot's tip and
// its blob backup at the same commit. It is taken before the underlying transactions are opened, not just around the
// commit: a metadata store's write connection pool is one connection (see
// sqlite.database.go), and a BEGUN transaction holding it would deadlock
// against the metadata backup (VACUUM INTO) waiting for that connection.
//
// A blob-only Txn (NewBlobOnlyTxn) never takes it. Several callers (e.g.
// deleteUtxoBlobs, deleteTxBlobs) open batched blob-only Txns while already
// holding an outer read-write Txn on the same goroutine, and Go's
// sync.RWMutex isn't reentrant: once a PauseCommits caller's Lock() is
// queued, a second RLock() from the goroutine that holds the first blocks
// too, and the outer Txn can never release.
func acquireCommitBarrier(ctx context.Context, t *Txn) error {
	if t.readWrite && t.db != nil {
		if err := t.db.commitBarrier.RLockContext(ctx); err != nil {
			return fmt.Errorf("acquire commit barrier: %w", err)
		}
		t.barrierHeld = true
	}
	return nil
}

// releaseCommitBarrierLocked releases the barrier acquired by
// acquireCommitBarrier, if held. Callers must hold t.lock.
func (t *Txn) releaseCommitBarrierLocked() {
	if t.barrierHeld {
		t.barrierHeld = false
		t.db.commitBarrier.RUnlock()
	}
}

// finishLocked marks the transaction terminal and releases its commit
// barrier hold. Every path in Commit and rollback that sets finished must
// go through it, because finished is also what makes a later
// Rollback/Release a no-op: a terminal path that sets the flag without
// releasing strands the shared hold for the process's lifetime, and the
// caller's deferred Release cannot repair it. That is not a bounded cost —
// PauseCommits then waits forever for a reader that will never release,
// and the barrier's writer preference blocks every read-write Txn
// constructed behind it. Releasing exactly once is safe to route
// everywhere because releaseCommitBarrierLocked clears barrierHeld before
// unlocking, so a repeat call is a no-op rather than an unmatched RUnlock
// (which cancellableBarrier panics on). Callers must hold t.lock.
func (t *Txn) finishLocked() {
	t.finished = true
	if t.writeContext != nil {
		t.writeContext.release()
	}
	t.separatelyCommittedBlocks = nil
	t.separatelyCommittedOffsets = nil
	t.releaseCommitBarrierLocked()
	t.releaseBlobPinLocked()
	if t.readSnapshotAdmissionHeld {
		t.readSnapshotAdmissionHeld = false
		t.db.releaseReadSnapshotAdmission()
	}
}

// releaseBlobPinLocked drops this transaction's pin on the blob store it
// opened on, if still held. Like releaseCommitBarrierLocked it clears the
// field before releasing, so routing it through finishLocked from every
// terminal path releases exactly once rather than panicking on an unmatched
// WaitGroup.Done. t.blobStore is deliberately left set: BlobStore must keep
// answering after the transaction finishes. Callers must hold t.lock.
func (t *Txn) releaseBlobPinLocked() {
	if t.blobPin == nil {
		return
	}
	pin := t.blobPin
	t.blobPin = nil
	pin.release()
}

func NewTxn(ctx context.Context, db *Database, readWrite bool) *Txn {
	return NewTxnContext(ctx, db, readWrite)
}

func nonNilContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// NewTxnContext creates a coordinated transaction whose metadata operations
// are canceled with ctx until Commit begins. Commit then completes independently
// of caller cancellation. Blob operations do not accept contexts, so callers
// doing long mixed-store scans must also check ctx between blob reads.
func NewTxnContext(ctx context.Context, db *Database, readWrite bool) *Txn {
	return newDatabaseTxn(ctx, db, readWrite, blockMutationNone)
}

func newDatabaseTxn(
	ctx context.Context,
	db *Database,
	readWrite bool,
	blockMutation blockMutationMode,
) *Txn {
	ctx = nonNilContext(ctx)
	t, err := newDatabaseTxnContext(
		ctx,
		context.WithoutCancel(ctx),
		db,
		readWrite,
		blockMutation,
	)
	if err != nil {
		panic("uncancelled transaction construction returned an error")
	}
	return t
}

func newDatabaseTxnContext(
	ctx context.Context,
	acquireCtx context.Context,
	db *Database,
	readWrite bool,
	blockMutation blockMutationMode,
) (*Txn, error) {
	t := &Txn{db: db, readWrite: readWrite, traceCtx: ctx}
	if err := acquireCommitBarrier(acquireCtx, t); err != nil {
		_ = t.Rollback()
		return nil, err
	}
	if blockMutation == blockMutationSerialized {
		if err := t.acquireBlockInventoryBeforeOpenContext(acquireCtx); err != nil {
			_ = t.Rollback()
			return nil, err
		}
	}
	pinBlobStoreForTxn(t, db)
	if bs := t.blobStore; bs != nil {
		t.blobTxn = bs.NewTransaction(readWrite)
	}
	if db.Metadata() == nil {
		t.cancelCtx = ctx
	}
	if ms := db.Metadata(); ms != nil {
		// Use the read connection pool for read-only transactions to
		// avoid contending with the SQLite write connection. This
		// prevents chainsync FindIntersect and snapshot calculations
		// from blocking on concurrent block processing.
		if readWrite {
			t.metadataTxn = ms.Transaction(t.metadataWriteContext(ctx))
		} else {
			t.metadataTxn = ms.ReadTransaction(ctx)
		}
		if t.metadataTxn == nil {
			db.logger.Warn(
				"metadata transaction is nil; callers must nil-check txn.Metadata()",
			)
		}
	}
	bindIndexerMetadata(t.blobTxn, t.metadataTxn, readWrite)
	return t, nil
}

// NewReadSnapshotContext creates a coordinated read transaction and returns
// the metadata tip that anchors it. pauseCommitPhaseContext brackets
// construction with both the logical destructive-transition barrier and the
// commit-phase barrier, so neither a multi-transaction rollback nor a combined
// commit can change blob data between opening the metadata and blob views.
// Construction waits for a commit in progress, not for every open read-write
// Txn to finish. Both holds are released as soon as the views are fixed; they
// are not held for the lifetime of the read.
//
// The metadata store's read-pool connection is reserved BEFORE those holds are
// taken, when the store supports it (types.ReadReserver). Beginning the read
// transaction is what waits for that pool, so reserving first keeps an
// exhausted-pool wait outside both barriers. Admission remains held until the
// returned transaction finishes and is capped below the pool size: a streamed
// HTTP response can otherwise occupy every connection for as long as its
// clients take to read, starving rollback's operational metadata reads. The
// transaction is still BEGUN inside the barrier, so the commit boundary the
// two views share is unchanged; a store that does not implement ReadReserver
// keeps the previous behavior exactly.
func NewReadSnapshotContext(
	ctx context.Context,
	db *Database,
) (*Txn, ochainsync.Tip, error) {
	return NewReadSnapshotWithAnchorContext(ctx, db, nil)
}

// NewReadSnapshotWithAnchorContext opens a coordinated read snapshot and runs
// anchor before allowing another commit. The callback may anchor an additional
// read-only store and register its release with Txn.OnFinish. It must not write
// or commit a transaction. An anchor error rolls back the opened snapshot;
// a panic propagates after the snapshot is released.
func NewReadSnapshotWithAnchorContext(
	ctx context.Context,
	db *Database,
	anchor func(*Txn) error,
) (*Txn, ochainsync.Tip, error) {
	ctx = nonNilContext(ctx)
	ms := db.Metadata()
	var reservation types.ReadReservation
	admissionHeld := false
	if reserver, ok := ms.(types.ReadReserver); ok {
		if err := db.acquireReadSnapshotAdmission(
			ctx,
			reserver.ReadSnapshotLimit(),
		); err != nil {
			return nil, ochainsync.Tip{}, fmt.Errorf(
				"admit read snapshot: %w",
				err,
			)
		}
		admissionHeld = true
		defer func() {
			if admissionHeld {
				db.releaseReadSnapshotAdmission()
			}
		}()
		reserved, err := reserver.ReserveRead(ctx)
		if err != nil {
			return nil, ochainsync.Tip{}, fmt.Errorf(
				"reserve metadata read connection for read snapshot: %w",
				err,
			)
		}
		reservation = reserved
	}
	// Release is a no-op once Begin has handed the connection to the
	// transaction, so this covers every path that gives up before then --
	// including the barrier acquire below failing on a cancelled ctx.
	if reservation != nil {
		defer reservation.Release()
	}

	resume, err := db.pauseCommitPhaseContext(ctx)
	if err != nil {
		return nil, ochainsync.Tip{}, fmt.Errorf(
			"pause commits for read snapshot: %w",
			err,
		)
	}
	defer resume()

	t := &Txn{db: db}
	t.transitionEpoch = db.destructiveTransitionEpoch.Load()
	t.transitionEpochSampled = true
	returned := false
	defer func() {
		if !returned {
			_ = safeRollback(t)
		}
	}()
	t.readSnapshotAdmissionHeld = admissionHeld
	admissionHeld = false
	pinBlobStoreForTxn(t, db)
	var tip ochainsync.Tip
	if ms != nil {
		if reservation != nil {
			t.metadataTxn = reservation.Begin()
		} else {
			t.metadataTxn = ms.ReadTransaction(ctx)
		}
		if t.metadataTxn == nil {
			return nil, tip, errors.Join(types.ErrNilTxn, t.Rollback())
		}
		if db.isIndexer() {
			var err error
			tip, err = ms.GetTip(t.metadataTxn)
			if err != nil {
				return nil, tip, fmt.Errorf(
					"anchor metadata read snapshot: %w",
					errors.Join(err, t.Rollback()),
				)
			}
		}
	}
	if bs := t.blobStore; bs != nil {
		t.blobTxn = bs.NewTransaction(false)
	}
	bindIndexerMetadata(t.blobTxn, t.metadataTxn, false)
	if !db.isIndexer() && t.blobTxn != nil {
		var err error
		tip, err = db.GetTip(t)
		if err != nil {
			return nil, tip, fmt.Errorf(
				"anchor read snapshot: %w",
				errors.Join(err, t.Rollback()),
			)
		}
	}
	if anchor != nil {
		if err := anchor(t); err != nil {
			return nil, tip, fmt.Errorf(
				"anchor read snapshot: %w",
				errors.Join(err, t.Rollback()),
			)
		}
	}
	returned = true
	return t, tip, nil
}

func NewBlobOnlyTxn(db *Database, readWrite bool) *Txn {
	return newBlobOnlyTxn(db, readWrite, blockMutationNone)
}

func newBlobOnlyTxn(
	db *Database,
	readWrite bool,
	blockMutation blockMutationMode,
) *Txn {
	t := &Txn{db: db, readWrite: readWrite}
	if blockMutation == blockMutationSerialized {
		t.acquireBlockInventoryBeforeOpen()
	}
	pinBlobStoreForTxn(t, db)
	if bs := t.blobStore; bs != nil {
		t.blobTxn = bs.NewTransaction(readWrite)
	}
	return t
}

func newBlobOnlyTxnContext(
	ctx context.Context,
	db *Database,
	readWrite bool,
	blockMutation blockMutationMode,
) (*Txn, error) {
	ctx = nonNilContext(ctx)
	t := &Txn{db: db, readWrite: readWrite, traceCtx: ctx}
	if blockMutation == blockMutationSerialized {
		if err := t.acquireBlockInventoryBeforeOpenContext(ctx); err != nil {
			return nil, err
		}
	}
	pinBlobStoreForTxn(t, db)
	if bs := t.blobStore; bs != nil {
		t.blobTxn = bs.NewTransaction(readWrite)
	}
	return t, nil
}

func (t *Txn) registerBlockInventoryRelease() {
	t.blockInventoryClaimed = true
	t.OnFinish(func() {
		t.db.blockInventoryMu.Unlock()
	})
}

func (t *Txn) acquireBlockInventoryBeforeOpen() {
	t.db.blockInventoryMu.Lock()
	t.registerBlockInventoryRelease()
}

func (t *Txn) acquireBlockInventoryBeforeOpenContext(ctx context.Context) error {
	if err := t.db.blockInventoryMu.LockContext(ctx); err != nil {
		return fmt.Errorf("acquire block inventory mutation gate: %w", err)
	}
	t.registerBlockInventoryRelease()
	return nil
}

func NewMetadataOnlyTxn(
	ctx context.Context,
	db *Database,
	readWrite bool,
) *Txn {
	ctx = nonNilContext(ctx)
	t := &Txn{db: db, readWrite: readWrite}
	if err := acquireCommitBarrier(context.WithoutCancel(ctx), t); err != nil {
		panic("uncancelled commit-barrier context returned an error")
	}
	// A metadata-only transaction opens no blob transaction, but it still
	// pins: BlobStore has to answer for it too, because helpers that take a
	// *Txn (recordBlobOrphansOnCommit and the blob-delete paths it counts
	// for) are reached with whichever transaction the caller happens to
	// hold.
	pinBlobStoreForTxn(t, db)
	if ms := db.Metadata(); ms != nil {
		if readWrite {
			t.metadataTxn = ms.Transaction(t.metadataWriteContext(ctx))
		} else {
			t.metadataTxn = ms.ReadTransaction(ctx)
		}
		if t.metadataTxn == nil {
			db.logger.Warn(
				"metadata transaction is nil; callers must nil-check txn.Metadata()",
			)
		}
	}
	return t
}

// NewStagedTxn creates a transaction that commits only what its callers stage
// on it for another store, such as the ledger's live UTxO set, through
// AfterCommit and OnFinish hooks. Its metadata view is a read-pool
// transaction, so it holds no write connection and a block commit does not
// wait for it. It holds the commit barrier like a read-write transaction, so
// a destructive transition still waits for it. A metadata write through it
// fails, because the underlying transaction is read-only.
func NewStagedTxn(ctx context.Context, db *Database) *Txn {
	ctx = nonNilContext(ctx)
	t := &Txn{db: db, readWrite: true, staged: true}
	if err := acquireCommitBarrier(context.WithoutCancel(ctx), t); err != nil {
		panic("uncancelled commit-barrier context returned an error")
	}
	pinBlobStoreForTxn(t, db)
	if ms := db.Metadata(); ms != nil {
		t.metadataTxn = ms.ReadTransaction(ctx)
		if t.metadataTxn == nil {
			db.logger.Warn(
				"metadata transaction is nil; callers must nil-check txn.Metadata()",
			)
		}
	}
	return t
}

// pinBlobStoreForTxn pins db's currently installed blob store for t's
// lifetime and records which store that was. Every constructor calls it
// before opening anything, so a transaction's blob work and the store that
// work runs against are chosen together, once — re-reading Database.Blob
// later could hand back a different store than the one blobTxn belongs to.
func pinBlobStoreForTxn(t *Txn, db *Database) {
	if db == nil {
		return
	}
	t.blobPin = db.pinBlobStore()
	t.blobStore = t.blobPin.blobStore()
}

func (t *Txn) DB() *Database {
	return t.db
}

// withMetadataForRecovery returns a Txn that adds a metadata read
// transaction to t's already-pinned blob handle, for a caller that holds a
// blob-only Txn (t.Metadata() == nil) but needs metadata access for a rare
// fallback path -- currently only ResolveUtxoCborWithRecovery's call into
// utxoRecoveryBlockForTx.
//
// It deliberately does not go through Database.Transaction (which calls
// pinBlobStoreForTxn and so re-pins whatever blob store is *currently*
// installed): t already pinned a store when it was constructed, and that is
// the store the caller's own resolve attempt just missed on. Re-pinning here
// would let a concurrent SetBlobStore swap hand recovery a different store
// than the one being recovered from -- silently failing to find data that is
// only in the old store, or (if the store were ever a writable target here)
// repairing the wrong one.
//
// The returned Txn's blobTxn/blobStore are the same values as t's, marked
// sharedBlob so Release/Rollback tears down only the metadata transaction
// opened here, not the borrowed blob handle -- t (or whatever constructed
// it) still owns that and keeps using it afterward. Only valid for a
// read-only t; the only current caller's t is always BlobTxn(false).
func (t *Txn) withMetadataForRecovery(
	ctx context.Context,
) (*Txn, func(), error) {
	ctx = nonNilContext(ctx)
	aug := &Txn{
		db: t.db,
		// readWrite carried over from t, not defaulted to false: it is
		// what repairUtxoBlob's IsReadWrite() check uses to decide
		// whether to write the recovered offset through this shared
		// blobTxn directly or open an independent transaction on the
		// same store. Forcing it false here would make a write-capable
		// caller's repair commit independently of the caller's own
		// transaction, so a later rollback of that caller would no
		// longer undo the repair.
		readWrite:  t.readWrite,
		blobTxn:    t.blobTxn,
		blobStore:  t.blobStore,
		sharedBlob: true,
	}
	if t.db != nil {
		if ms := t.db.Metadata(); ms != nil {
			if aug.readWrite {
				if err := t.db.commitBarrier.RLockContext(ctx); err != nil {
					return nil, nil, fmt.Errorf(
						"acquire metadata recovery barrier: %w",
						err,
					)
				}
				aug.barrierHeld = true
			}
			if aug.readWrite {
				aug.metadataTxn = ms.Transaction(aug.metadataWriteContext(ctx))
			} else {
				aug.metadataTxn = ms.ReadTransaction(ctx)
			}
			if aug.metadataTxn == nil {
				cleanupErr := aug.Rollback()
				if err := ctx.Err(); err != nil {
					return nil, nil, errors.Join(err, cleanupErr)
				}
				return nil, nil, errors.Join(types.ErrNilTxn, cleanupErr)
			}
		}
	}
	return aug, aug.Release, nil
}

// withBlobForRecovery returns a Txn that adds a fresh blob transaction to
// t's already-pinned blob store, for a caller that holds a metadata-only
// Txn (t.Blob() == nil) but needs blob access for a rare fallback path --
// currently only ResolveUtxoCborWithRecovery's call into
// utxoRecoveryBlockForTx/recoverUtxoCbor, which fetches the producing
// block's raw CBOR from the blob store. Without that handle,
// BlockByPointTxn returned ErrNilTxn instead of reconstructing the CBOR.
//
// This needs no sharedBlob-style ownership guard on the blob side:
// NewMetadataOnlyTxn already pins t's blob store (BlobStore-dependent
// helpers like recordBlobOrphansOnCommit work off any *Txn a caller
// happens to hold), it just never opens a transaction on it. This opens a
// genuinely new one, on that same already-pinned store rather than
// whatever store is *currently* installed -- reusing t's own pin instead
// of taking a new one, for the identical reason withMetadataForRecovery's
// own doc comment gives. Because aug fully owns this blobTxn (not
// borrowed from t), Release/Commit/Rollback tear it down normally;
// sharedBlob is deliberately left false.
//
// aug.metadataTxn, on the other hand, *is* borrowed from t -- the mirror
// image of withMetadataForRecovery's borrowed blobTxn, marked
// sharedMetadata for the identical reason: Commit/rollback must not act
// on a metadata handle this Txn doesn't own. Without the marker, releasing
// aug would roll back t's metadata transaction and discard uncommitted writes.
//
// aug.readWrite is hardcoded false regardless of t's own readWrite: aug's
// cleanup is always aug.Release, which unconditionally rolls back
// (Release calls Rollback, never Commit), so aug.blobTxn can never
// outlive this one recovery call. repairUtxoBlob checks
// txn.IsReadWrite() to decide whether to write the recovered offset
// through the given txn's own blob handle (its caller's responsibility to
// later commit) or open and commit an independent write transaction of
// its own. A write-capable t made aug.readWrite true too, which put
// repairUtxoBlob on the first branch -- writing into aug.blobTxn as if
// its eventual commit were someone else's job, when aug.blobTxn's only
// possible fate is the rollback above. A write-capable augmented transaction
// would silently discard every repair. Forcing false here routes every repair through
// repairUtxoBlob's independent-writer branch instead, which commits on
// its own.
func (t *Txn) withBlobForRecovery() (*Txn, func()) {
	aug := &Txn{
		db:             t.db,
		readWrite:      false,
		metadataTxn:    t.metadataTxn,
		sharedMetadata: true,
		blobStore:      t.blobStore,
	}
	if aug.blobStore != nil {
		aug.blobTxn = aug.blobStore.NewTransaction(aug.readWrite)
	}
	// An IndexerDB keeps its CBOR entries with t's metadata, so a repair
	// written through this handle commits with t rather than in a second
	// write transaction, which a store with one writer would wait on behind
	// t forever.
	bindIndexerMetadata(aug.blobTxn, aug.metadataTxn, t.readWrite && !t.staged)
	return aug, aug.Release
}

// BlobStore returns the blob store this transaction was opened on, which is
// the store its Blob transaction handle belongs to and the one every blob
// operation in the transaction must use. It is stable for the transaction's
// lifetime even if the database's installed store is replaced meanwhile, and
// it is nil when no blob store was installed at construction.
func (t *Txn) BlobStore() blob.BlobStore {
	return t.blobStore
}

// Metadata returns the underlying metadata transaction handle
func (t *Txn) Metadata() types.Txn {
	return t.metadataTxn
}

// Blob returns the blob transaction handle
func (t *Txn) Blob() types.Txn {
	return t.blobTxn
}

// IsReadWrite reports whether the transaction was opened for writing.
func (t *Txn) IsReadWrite() bool {
	return t.readWrite
}

// IsCommitted reports whether this transaction reached a successful commit.
// It waits for an in-progress commit to publish its result.
func (t *Txn) IsCommitted() bool {
	t.lock.Lock()
	defer t.lock.Unlock()
	return t.committed.Load()
}

// CommitPublished reports the published commit state without waiting for a
// commit in progress. Snapshot anchors that already exclude commits use it
// while holding the database commit-phase barrier. A false result alone does
// not imply that metadata writes are still invisible to ordinary readers.
func (t *Txn) CommitPublished() bool {
	return t.committed.Load()
}

// MarkBlockCborCommittedSeparately marks a block written outside this
// transaction so reads can use a fresh blob snapshot if the shared cache misses.
func (t *Txn) MarkBlockCborCommittedSeparately(slot uint64, hash [32]byte) {
	if t == nil {
		return
	}
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.finished {
		return
	}
	if t.separatelyCommittedBlocks == nil {
		t.separatelyCommittedBlocks = make(map[blockKey]struct{})
	}
	t.separatelyCommittedBlocks[blockKey{slot: slot, hash: hash}] = struct{}{}
}

func (t *Txn) blockCborCommittedSeparately(slot uint64, hash [32]byte) bool {
	if t == nil {
		return false
	}
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.finished {
		return false
	}
	_, ok := t.separatelyCommittedBlocks[blockKey{slot: slot, hash: hash}]
	return ok
}

// markOffsetsCommittedSeparately records blob keys written outside this
// transaction so later reads of them bypass its snapshot.
func (t *Txn) markOffsetsCommittedSeparately(keys [][]byte) {
	if t == nil || len(keys) == 0 {
		return
	}
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.finished {
		return
	}
	if t.separatelyCommittedOffsets == nil {
		t.separatelyCommittedOffsets = make(map[string]struct{}, len(keys))
	}
	for _, key := range keys {
		t.separatelyCommittedOffsets[string(key)] = struct{}{}
	}
}

// blobHandleFor returns the blob handle a read of key must use. It is the
// transaction's own handle, unless key was committed outside it, in which case
// it is a fresh read snapshot that the returned release func discards. key is
// built lazily because most transactions have no such keys.
func (t *Txn) blobHandleFor(key func() []byte) (types.Txn, func()) {
	noop := func() {}
	if t == nil {
		return nil, noop
	}
	t.lock.Lock()
	routed := !t.finished && len(t.separatelyCommittedOffsets) > 0
	if routed {
		_, routed = t.separatelyCommittedOffsets[string(key())]
	}
	handle := t.blobTxn
	store := t.blobStore
	t.lock.Unlock()
	if !routed || store == nil {
		return handle, noop
	}
	snapshot := store.NewTransaction(false)
	return snapshot, func() { _ = snapshot.Rollback() }
}

func (t *Txn) utxoBlobHandle(txId []byte, outputIdx uint32) (types.Txn, func()) {
	return t.blobHandleFor(func() []byte {
		return types.UtxoBlobKey(txId, outputIdx)
	})
}

func (t *Txn) txBlobHandle(txHash []byte) (types.Txn, func()) {
	return t.blobHandleFor(func() []byte { return types.TxBlobKey(txHash) })
}

// AfterCommit registers fn to run after this transaction commits durably.
// Callbacks run in registration order, once, only on a successful Commit; a
// rollback or a failed commit never fires them. Use it for side effects that
// must reflect committed state only — e.g. metrics that must not count work a
// rollback discards. Registration concurrent with, or after, a successful
// Commit joins the serialized callback drain instead of being lost. Callbacks
// run without the transaction lock held, so they may register another callback.
// A callback that panics has its panic recovered and logged: it does not
// propagate to Commit's caller, abort the other callbacks in the drain, or
// wedge the dispatch loop for callbacks registered afterward.
func (t *Txn) AfterCommit(fn func()) {
	if fn == nil {
		return
	}
	t.lock.Lock()
	if t.finished && !t.committed.Load() {
		t.lock.Unlock()
		return
	}
	t.afterCommit = append(t.afterCommit, fn)
	if !t.committed.Load() || t.dispatching {
		t.lock.Unlock()
		return
	}
	t.dispatching = true
	t.lock.Unlock()
	t.dispatchAfterCommit()
}

func (t *Txn) dispatchAfterCommit() {
	for {
		t.lock.Lock()
		callbacks := t.afterCommit
		t.afterCommit = nil
		if len(callbacks) == 0 {
			t.dispatching = false
			t.lock.Unlock()
			return
		}
		t.lock.Unlock()
		for _, fn := range callbacks {
			t.runAfterCommitCallback(fn)
		}
	}
}

// ErrTxnPanic identifies an error produced by recovering a panic raised by
// transaction-related work, as opposed to an ordinary error a caller
// returned deliberately. Every transaction worker that can convert a panic
// into an error return (Txn.Do; ledger.DatabaseWorkerPool.executeOperation)
// wraps it with this sentinel via NewTxnPanicError, so a caller can tell
// "the underlying operation failed" (an ordinary error) apart from
// "something the operation didn't expect to fail this way panicked" (this)
// with a single errors.Is check, regardless of which worker recovered it.
var ErrTxnPanic = errors.New("transaction worker panicked")

// NewTxnPanicError formats a recovered panic value r (from the given
// worker/context label) into an error wrapping ErrTxnPanic. It is the
// shared error half of the panic contract documented below; logTxnPanic is
// the shared logging half.
func NewTxnPanicError(context string, r any) error {
	return fmt.Errorf("%w: %s: %v", ErrTxnPanic, context, r)
}

// Panic contract for transaction workers (this function and Do, below,
// plus ledger.DatabaseWorkerPool.executeOperation): a panic raised by
// transaction-related work is always recovered and logged with its stack
// trace via logTxnPanic, and -- when the worker has anywhere to put it -- an
// error wrapping ErrTxnPanic via NewTxnPanicError, before the recovering
// deferred func decides what happens next. What differs between workers is
// only that next step, and the difference tracks whether the worker has a
// caller to hand the result to:
//   - Do and executeOperation both run underneath a caller that is
//     synchronously waiting on a result (Do's caller on the stack;
//     executeOperation's via its result channel), so both convert the
//     panic into a returned ErrTxnPanic-wrapped error instead of crashing
//     that caller's goroutine out from under it. Do additionally rolls
//     back before returning, since it -- unlike executeOperation, whose
//     OpFunc owns any transaction it opened -- is itself the transaction
//     boundary.
//   - runAfterCommitCallback runs detached on the dispatch loop, after the
//     registering caller has already moved on and after the transaction
//     has already durably committed; there is nobody left to hand a
//     result to, and it may be only one of several callbacks in the
//     current drain. Returning or re-panicking here would drop every
//     other callback already dequeued for this drain and strand every
//     callback registered afterward (see the comment below), so it logs
//     and continues instead -- the one case where the contract's error
//     half has nowhere to go.
//
// logTxnPanic implements the shared logging half of that contract so every
// path reports a panic identically; it never itself panics, even when
// logger is nil (a bare Txn built directly for a test may have no db, and
// so no logger, but must still finish the corresponding cleanup).
func logTxnPanic(logger *slog.Logger, msg string, r any) {
	if logger == nil {
		return
	}
	logger.Error(
		msg,
		"panic", fmt.Sprintf("%v", r),
		"stack", string(debug.Stack()),
	)
}

// runAfterCommitCallback runs a single after-commit callback. See the panic
// contract above Do: a panic here is logged, not propagated, because a
// panic escaping the drain loop would leave dispatching=true, silently
// stranding every callback registered afterward, and would drop the
// callbacks already dequeued for this drain.
func (t *Txn) runAfterCommitCallback(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			logTxnPanic(t.logger(), "panic in after-commit callback", r)
		}
	}()
	fn()
}

// OnFinish registers fn to run once this transaction has reached its terminal
// state, on every path that gets it there: a successful commit, a failed
// commit, an explicit Rollback, a Release, and the rollback Commit performs for
// a read-only transaction. Callbacks registered before the transaction finishes
// run in registration order, exactly once, without the transaction lock held.
//
// It is deliberately weaker than AfterCommit, and that is the point. AfterCommit
// carries a durability claim ("this transaction committed") and so does not fire
// on rollback; OnFinish carries only a lifetime claim ("this transaction is
// over"). Anything acquired for the transaction's lifetime -- a lock, a lease, a
// barrier hold -- must be released from OnFinish, because releasing it from
// AfterCommit strands it for good on every rollback, and a stranded hold is a
// deadlock rather than the bounded loss a missing side effect would be.
//
// Registration on an already-finished transaction runs fn immediately rather
// than dropping it, so an acquire-then-register sequence cannot lose its release
// to a transaction that concluded in between. This includes registration from
// a callback already being dispatched: the nested callback runs immediately and
// may therefore precede callbacks that were queued before the transaction
// finished. A callback that panics has its
// panic recovered and logged: it neither reaches the goroutine that finished the
// transaction nor stops the remaining callbacks from running, so one caller's
// bug cannot strand another caller's hold.
func (t *Txn) OnFinish(fn func()) {
	if fn == nil {
		return
	}
	t.lock.Lock()
	if t.finished {
		t.lock.Unlock()
		t.runFinishCallback(fn)
		return
	}
	t.onFinish = append(t.onFinish, fn)
	t.onFinishArmed.Store(true)
	t.lock.Unlock()
}

// dispatchOnFinish drains the OnFinish callbacks. Every terminal path calls it
// after releasing t.lock, so callbacks may take locks of their own and may call
// back into the transaction. It re-checks finished under the lock because
// Commit's deferred cleanup also runs on the path where a provider panicked
// mid-commit: there the transaction is not terminal yet -- the recovery rollback
// still owns that transition -- and firing "this transaction is over" before it
// actually is would release a hold the transaction still needs. Registrations
// made after finished is set run inline in OnFinish and never join this queue.
func (t *Txn) dispatchOnFinish() {
	if !t.onFinishArmed.Load() {
		return
	}
	t.lock.Lock()
	if !t.finished {
		t.lock.Unlock()
		return
	}
	callbacks := t.onFinish
	t.onFinish = nil
	t.lock.Unlock()
	for _, fn := range callbacks {
		t.runFinishCallback(fn)
	}
}

// runFinishCallback runs a single OnFinish callback, recovering and logging any
// panic. See OnFinish for why a panicking callback must not escape.
func (t *Txn) runFinishCallback(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			logTxnPanic(t.logger(), "panic in transaction finish callback", r)
		}
	}()
	fn()
}

// logger returns the transaction's logger, or nil if this Txn was built
// without a db (as bare Txn{} literals in tests do).
func (t *Txn) logger() *slog.Logger {
	if t.db == nil {
		return nil
	}
	return t.db.logger
}

type savepointTxn interface {
	SavePoint(string) error
	RollbackTo(string) error
}

// SavePoint creates a metadata transaction savepoint. Blob stores do not expose
// savepoints, so callers that write blob keys before rolling back to a savepoint
// must explicitly clean those keys up.
func (t *Txn) SavePoint(name string) error {
	if t.metadataTxn == nil {
		return types.ErrNilTxn
	}
	savepointer, ok := t.metadataTxn.(savepointTxn)
	if !ok {
		return types.ErrTxnWrongType
	}
	return savepointer.SavePoint(name)
}

// RollbackTo rolls the metadata transaction back to a previous savepoint. Blob
// writes are unaffected; see SavePoint.
func (t *Txn) RollbackTo(name string) error {
	if t.metadataTxn == nil {
		return types.ErrNilTxn
	}
	savepointer, ok := t.metadataTxn.(savepointTxn)
	if !ok {
		return types.ErrTxnWrongType
	}
	return savepointer.RollbackTo(name)
}

// Do executes the specified function in the context of the transaction. Any
// errors returned will result in the transaction being rolled back. If the
// function panics, the transaction is rolled back and Do returns an error
// wrapping ErrTxnPanic instead of letting the panic escape -- see the panic
// contract above runAfterCommitCallback for how this fits the same contract
// as executeOperation and why runAfterCommitCallback itself cannot do the
// same.
func (t *Txn) Do(fn func(*Txn) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logTxnPanic(
				t.logger(),
				"panic in transaction function, ensuring rollback",
				r,
			)
			// Attempt rollback to ensure transaction is cleaned up. This
			// call is itself already inside Do's one recovery defer, so a
			// second panic from Rollback (or the underlying store's
			// Rollback it calls) would otherwise propagate straight out
			// of this already-executing deferred function -- the
			// outermost frame in Do -- and crash the goroutine instead of
			// returning the converted error below. safeRollback recovers
			// that second panic too, so Do always returns rather than
			// ever re-panicking.
			if rbErr := safeRollback(t); rbErr != nil {
				logTxnPanic(t.logger(), "rollback failed after panic", rbErr)
				err = fmt.Errorf(
					"%w (rollback also failed: %w)",
					NewTxnPanicError("transaction function", r),
					rbErr,
				)
				return
			}
			err = NewTxnPanicError("transaction function", r)
		}
	}()

	if t.cancelCtx != nil {
		select {
		case <-t.cancelCtx.Done():
			ctxErr := t.cancelCtx.Err()
			if rbErr := t.Rollback(); rbErr != nil {
				return fmt.Errorf(
					"rollback failed: %w: original error: %w",
					rbErr,
					ctxErr,
				)
			}
			return ctxErr
		default:
		}
	}
	if fnErr := fn(t); fnErr != nil {
		if rbErr := t.Rollback(); rbErr != nil {
			return fmt.Errorf(
				"rollback failed: %w: original error: %w",
				rbErr,
				fnErr,
			)
		}
		return fnErr
	}
	if commitErr := t.Commit(); commitErr != nil {
		return fmt.Errorf("commit failed: %w", commitErr)
	}
	return nil
}

// safeRollback calls t.Rollback(), recovering and converting to an error
// any panic Rollback itself (or the underlying blob/metadata store's
// Rollback it calls) raises. See the comment at its call site in Do for
// why this recovery must be nested rather than relying on Do's own.
func safeRollback(t *Txn) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("rollback panicked: %v", r)
		}
	}()
	return t.Rollback()
}

func (t *Txn) Commit() error {
	t.lock.Lock()
	dispatchAfterUnlock := false
	commitPhaseHeld := false
	defer func() {
		// A provider may panic while writing the tip or committing either
		// store. Release both synchronization primitives
		// before that panic reaches Txn.Do's recovery handler, so its Rollback
		// can reacquire t.lock and finish the underlying transactions. Do not
		// mark the transaction finished here: the recovery rollback still owns
		// that transition. releaseCommitBarrierLocked is idempotent, so normal
		// terminal paths may already have released it through finishLocked.
		// The blob-store pin is deliberately not released here: that recovery
		// rollback still rolls back blobTxn, which belongs to the pinned
		// store, so dropping the pin early could let a concurrent
		// SetBlobStore's drain return -- and its caller close that store --
		// while the rollback is still running against it. finishLocked
		// releases it once the rollback concludes.
		if commitPhaseHeld {
			t.db.commitPhase.RUnlock()
		}
		t.releaseCommitBarrierLocked()
		t.lock.Unlock()
		// Release lifetime holds before running after-commit side effects:
		// dispatchOnFinish is a no-op unless the transaction actually reached
		// its terminal state, and an after-commit callback that blocks must not
		// hold a lifetime hold open behind it.
		t.dispatchOnFinish()
		if dispatchAfterUnlock {
			t.dispatchAfterCommit()
		}
	}()
	if t.finished {
		return nil
	}
	// Fail fast if neither store is available for a read-write transaction
	if t.readWrite && !t.staged && t.blobTxn == nil && t.metadataTxn == nil {
		t.finishLocked()
		return types.ErrNoStoreAvailable
	}
	// No need to commit for read-only, but we do want to free up resources
	if !t.readWrite {
		return t.rollback()
	}
	if t.writeContext != nil {
		if err := t.writeContext.beginCommit(); err != nil {
			return errors.Join(err, t.rollback())
		}
	}
	// A read snapshot opening its metadata view before this commit and its
	// blob view after it would pair two commit boundaries, so both store
	// commits run under commitPhase's shared side.
	if t.barrierHeld {
		t.db.holdCommitPhase()
		commitPhaseHeld = true
	}
	tipWritten, err := t.writeRetreatingTip()
	if err != nil {
		return errors.Join(
			fmt.Errorf("write tip before commit: %w", err), t.rollback(),
		)
	}
	// Commit blob transaction first (so if this fails, metadata never
	// commits). Guarded by !t.sharedBlob for the same ownership reason as
	// rollback's identical guard: t.blobTxn is borrowed from another Txn
	// (see withMetadataForRecovery), and committing it here would commit its
	// owner's transaction out from under it.
	if t.blobTxn != nil && !t.sharedBlob {
		if err := t.commitBlob(); err != nil {
			// Blob commit failed - rollback metadata only. Skipped when
			// sharedMetadata: that handle is borrowed (see
			// withBlobForRecovery), so a failure in this Txn's own blob
			// commit is not this Txn's ownership to roll back for.
			// Note: Most DB engines auto-rollback on commit failure
			if t.metadataTxn != nil && !t.sharedMetadata {
				_ = t.metadataTxn.Rollback()
			}
			t.finishLocked()
			return fmt.Errorf("blob commit failed: %w", err)
		}
		// Make the blob commit durable before the metadata commit that
		// references it. Committing blob first only keeps the blob store ahead
		// of the metadata tip in memory; on disk the two stores flush on very
		// different schedules (SQLite at WAL checkpoints, Badger when its
		// 128MiB memtable rotates, which at chain tip can take hours), so
		// without this barrier an unclean host shutdown leaves a durable
		// metadata tip pointing at blocks the blob store discarded. Startup
		// reconciliation can trim a blob store that is ahead but cannot rebuild
		// blocks missing beneath the ledger tip; it rolls the ledger back
		// instead, and that rollback is far more destructive than one fsync per
		// commit. Only combined transactions pay the cost -- blob-only bulk
		// paths sync at their own barriers, and Sync is a store-wide flush, so
		// the next combined commit also makes those batches durable.
		if blobStore := t.blobStore; blobStore != nil &&
			t.metadataTxn != nil && !t.sharedMetadata {
			if syncErr := blobStore.Sync(); syncErr != nil {
				_ = t.metadataTxn.Rollback()
				t.finishLocked()
				// The blob transaction is committed while metadata is not,
				// which is the inconsistency a failed metadata commit
				// leaves behind, so it is reported the same way.
				err := fmt.Errorf("blob sync failed: %w", syncErr)
				t.db.logger.Error(
					"partial commit: blob committed, blob sync failed",
					"error", syncErr,
				)
				return PartialCommitError{MetadataErr: err}
			}
		}
	}
	// Commit metadata transaction. Guarded by !t.sharedMetadata for the
	// same ownership reason as the blob-commit guard above: committing a
	// borrowed metadataTxn here would commit its owner's transaction out
	// from under it.
	if t.metadataTxn != nil && !t.sharedMetadata {
		if err := t.metadataTxn.Commit(); err != nil {
			_ = t.metadataTxn.Rollback()
			t.finishLocked()
			// Only return PartialCommitError when blob was actually committed.
			// Per docstring, this error type signifies "blob commits but metadata fails."
			// When t.blobTxn == nil (metadata-only txn), no blob was committed.
			if t.blobTxn != nil {
				t.db.logger.Error(
					"partial commit: blob committed, metadata failed",
					"error", err,
				)
				// Return PartialCommitError so callers can detect with
				// errors.Is(err, types.ErrPartialCommit) and trigger recovery
				return PartialCommitError{MetadataErr: err}
			}
			return fmt.Errorf("metadata commit failed: %w", err)
		}
	}
	// An advancing tip follows the metadata commit it describes and
	// precedes every after-commit side effect, the LedgerDB update among
	// them, so a stop here leaves both the tip and the LedgerDB at the
	// earlier block.
	if _, staged := t.stagedTip(); staged && !tipWritten &&
		t.metadataTxn != nil && !t.sharedMetadata {
		if err := t.writeStagedTip(false); err != nil {
			t.finishLocked()
			return fmt.Errorf("write tip after commit: %w", err)
		}
	}
	// The metadata rows above the tip are gone, so nothing is left to
	// repeat. A failure leaves the mark for the next start to act on.
	if (tipWritten || t.revertsTip()) &&
		t.metadataTxn != nil && !t.sharedMetadata {
		if err := t.clearTipRevertPending(); err != nil {
			t.db.logger.Warn(
				"failed to clear the pending tip revert mark",
				"error", err,
			)
		}
	}
	t.committed.Store(true)
	t.dispatching = true
	t.finishLocked()
	dispatchAfterUnlock = true
	return nil
}

func (t *Txn) Rollback() error {
	// The unlock stays deferred: a store's own Rollback can panic, and losing
	// the unlock to that panic would wedge every later call on this transaction
	// -- including the recovery Rollback that Do issues. Only the dispatch moves
	// outside the lock, because OnFinish callbacks may take locks of their own.
	// See OnFinish.
	err := func() error {
		t.lock.Lock()
		defer t.lock.Unlock()
		return t.rollback()
	}()
	t.dispatchOnFinish()
	return err
}

func (t *Txn) rollback() error {
	if t.finished {
		return nil
	}
	// Deferred, not a plain trailing call: a panicking provider Rollback
	// below (blobTxn or metadataTxn) must not skip marking the
	// transaction finished and releasing its commit barrier hold, or
	// that hold leaks for the process's lifetime -- see finishLocked's
	// own doc comment. Do's safeRollback recovers the panic that skips
	// past this defer's own call site, but only after this defer has
	// already run during the panic unwind.
	defer t.finishLocked()
	var errs []error
	if t.blobTxn != nil && !t.sharedBlob {
		if err := safeProviderRollback(t.logger(), t.blobTxn); err != nil {
			errs = append(errs, fmt.Errorf("blob rollback: %w", err))
		}
	}
	if t.metadataTxn != nil && !t.sharedMetadata {
		if err := safeProviderRollback(t.logger(), t.metadataTxn); err != nil {
			errs = append(errs, fmt.Errorf("metadata rollback: %w", err))
		}
	}
	return errors.Join(errs...)
}

// safeProviderRollback calls txn.Rollback(), recovering, logging, and
// converting to an ErrTxnPanic-wrapped error any panic it raises. Without
// the recovery, a panic from the blob store's Rollback would skip the
// metadata store's Rollback entirely (and vice versa): rollback's own
// finishLocked defer would still mark the transaction finished, but
// finished is exactly what makes a later Rollback/Release call a no-op, so
// there would be no way to ever retry the provider whose Rollback never
// ran -- silently leaking its connection/transaction for the process's
// lifetime. logTxnPanic is called here directly (not left to a caller)
// because this can be reached from Do's ordinary-error path -- fn
// returned a normal error, and this provider's Rollback then panics while
// cleaning up -- which has no other recover site to log through; the
// panic contract promises every panic is logged, not just the ones that
// happen to bubble through Do's own recovery block. The error is wrapped
// with ErrTxnPanic (not a bare fmt.Errorf) for the matching reason:
// errors.Is(err, ErrTxnPanic) must identify this panic too, regardless of
// which of Do's two call paths reaches it.
func safeProviderRollback(logger *slog.Logger, txn types.Txn) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logTxnPanic(logger, "panic during provider rollback", r)
			err = NewTxnPanicError("provider rollback", r)
		}
	}()
	return txn.Rollback()
}

// Release releases transaction resources. For read-only transactions, this
// releases locks and resources. For read-write transactions, this is equivalent
// to Rollback. Use this in defer statements for clean resource cleanup.
// Errors are logged but not returned, making this safe for deferred calls.
func (t *Txn) Release() {
	if err := t.Rollback(); err != nil {
		t.db.logger.Debug(
			"transaction release failed",
			"error", err,
			"read_write", t.readWrite,
		)
	}
}

// commitBlob commits the blob transaction inside its trace region. The region
// is ended by defer so a panicking commit cannot leave it open; StartRegion,
// unlike WithRegion, costs one atomic load when no trace is running.
func (t *Txn) commitBlob() error {
	if t.traceCtx != nil {
		defer rtrace.StartRegion(t.traceCtx, tracing.RegionBlobCommit).End()
	}
	return t.blobTxn.Commit()
}
