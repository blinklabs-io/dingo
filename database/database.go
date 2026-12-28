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

package database

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/database/leiosdb"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	immplugin "github.com/blinklabs-io/dingo/database/plugin/immutable"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/prometheus/client_golang/prometheus"
)

var DefaultConfig = &Config{
	DataDir: ".dingo",
}

// Config represents the configuration for a database instance
type Config struct {
	PromRegistry prometheus.Registerer
	Logger       *slog.Logger
	DataDir      string
	StorageMode  string // "core" or "api"
	// Role is empty for the ledger's own database and RoleIndexer for the
	// IndexerDB.
	Role string
	// IndexerProfile names a restricted partial IndexerDB schema.
	IndexerProfile string
	// IndexerLayout is "split" beside an IndexerDB and "shared" without one;
	// empty means the caller does not know it and the indexer_layout gate is
	// left unchecked.
	IndexerLayout string
	Network       string // Cardano network name (e.g. "preview", "mainnet")
	CacheConfig   CborCacheConfig
	// StrictUtxoValidation, when true, turns an unrecoverable consumed UTxO
	// (not present in the metadata store and not reconstructable from the
	// blob store) into a hard error for blocks past the recorded Mithril
	// trust boundary (the "mithril_ledger_slot" sync state key), instead of
	// silently skipping it. Past that boundary the node should have complete
	// producer history, so a miss indicates real corruption or a bug rather
	// than an expected gap. Leave disabled (the default) when bootstrapping
	// from a non-genesis chainsync intersect point without a Mithril
	// snapshot import, where pre-intersect UTxOs are legitimately absent.
	StrictUtxoValidation bool
	// NetworkMagic is the protocol magic. It is the real network
	// discriminator: a custom or devnet database may have an empty Network
	// while still needing identity enforcement.
	NetworkMagic uint32
	// StartEra is the experimental start era ("dijkstra" or empty).
	StartEra string
	// AlonzoLovelacePerUtxoWord is Alonzo genesis' lovelacePerUTxOWord. It
	// is supplied by the configuration layer solely so a database carrying
	// the pre-gouroboros-v0.205.7 per-byte value in its Alonzo
	// protocol-parameter rows can be repaired in place instead of resynced
	// (see alonzo_pparams_unit.go). Zero means "not supplied", which leaves
	// such a database failing closed.
	AlonzoLovelacePerUtxoWord uint64
	// BlobPlugin and MetadataPlugin name the storage providers that
	// produced this database.
	BlobPlugin     string
	MetadataPlugin string
	// Immutable configures the ImmutableDB of promoted block bodies.
	Immutable ImmutableConfig
}

// RoleIndexer is the Config.Role of an IndexerDB.
const RoleIndexer = "indexer"

// RoleReleased is the Config.Role of a v0.94.2 database opened as the source
// of the migration that moves its ledger state into the LedgerDB. Only that
// migration opens one.
const RoleReleased = "released"

// Stores contains the provider-owned storage services injected into a
// Database. Their lifecycle remains owned by the plugin host.
type Stores struct {
	Blob     blob.BlobStore
	Metadata metadata.MetadataStore
	// Immutable provides the ImmutableDB. It is required only when the
	// database uses one: a recorded state or an enabled configuration.
	Immutable immplugin.ImmutableDB
	// Leios is the endorser-block store. Nil lets the Database open its own
	// under the data directory on first use and close it with Close.
	Leios leiosdb.Store
	// LeiosPeer is the database whose endorser-block store the new Database
	// reads and never opens or closes, as the IndexerDB reads the ledger's.
	// It is installed before init runs, which can read a closure through the
	// Leios store.
	LeiosPeer *Database
}

// isNilStore reports whether an injected store is a nil interface or an
// interface wrapping a typed nil pointer, which would pass a plain == nil check
// but panic when the store is used.
func isNilStore(store any) bool {
	if store == nil {
		return true
	}
	v := reflect.ValueOf(store)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// Database represents our data storage services
type Database struct {
	config   *Config
	logger   *slog.Logger
	metadata metadata.MetadataStore
	// gatesMu serialises the ledger's node settings read-modify-write;
	// memGates holds them when there is no data directory to keep them in.
	gatesMu  sync.Mutex
	memGates nodesettings.Values
	// liveUtxo is set when the ledger holds the live UTxO set outside the
	// metadata store; see SetLiveUtxoSource.
	liveUtxo bool
	// liveOutputs, when set, answers reads of an active output whose block
	// history has expired; see SetLiveOutputs.
	liveOutputs atomic.Pointer[types.LiveOutputReader]
	// txIndex lists the transactions applied after a slot when the LedgerDB
	// holds the transaction index; see SetLiveUtxoSource.
	txIndex types.TxIndexSource
	// rolledBackBlocksReleased is set once a release has found no rolled-back
	// block body left, and cleared whenever one is kept, so a rollback that
	// kept none does not scan for them.
	rolledBackBlocksReleased atomic.Bool
	// rolledBackBlockHold keeps rolled-back bodies from release; see
	// SetRolledBackBlockHold.
	rolledBackBlockHold atomic.Pointer[RolledBackBlockHold]
	// nonceSource serves rollback nonce reads when there is no metadata store;
	// see SetNonceSource.
	nonceSource atomic.Pointer[NonceSource]
	// epochSource serves epoch and era switch reads when there is no metadata
	// store; see SetEpochSource.
	epochSource atomic.Pointer[EpochSource]
	// pparamsSource serves protocol parameter, update proposal and sync
	// marker reads when there is no metadata store; see SetPParamsSource.
	// pparamsSourceLoaded caches that it holds them all.
	pparamsSource       atomic.Pointer[PParamsSource]
	pparamsSourceLoaded atomic.Bool
	// poolSource serves pool reads when there is no metadata store.
	poolSource atomic.Pointer[PoolSource]
	// blobRef is the installed blob store, guarded by blobMu. See
	// blob_store.go for the ownership, locking, and replacement rules that
	// apply to both fields; nothing outside that file touches blobRef
	// directly.
	blobRef *blobStoreRef
	blobMu  sync.RWMutex
	// blockInventoryMu serializes transactions that update the persisted block
	// inventory. Cloud stores do not provide optimistic write-conflict
	// detection, so the lock is held until commit or rollback rather than only
	// around the read-modify-write operation. Its context-aware acquire keeps a
	// cancelled caller from remaining stuck behind a long-running batch.
	blockInventoryMu cancellableMutex
	// retained caches the start of retained block history; see
	// retained_bound.go.
	retained retainedBound

	// immutable is the ImmutableDB handle; nil until a state record exists.
	immutable *immutableRuntime
	// immutableDB is the injected ImmutableDB service; nil when the caller
	// supplied none.
	immutableDB immplugin.ImmutableDB
	// leios is the lazily opened endorser-block store; see leios.go.
	leiosMu sync.Mutex
	leios   leiosStoreState

	cborCache       *TieredCborCache
	sizeMetricsStop chan struct{}
	// extraDiskSizes are disk figures other components report under
	// dingo_database_size_bytes; see RegisterDiskSizeSource.
	extraDiskMu     sync.Mutex
	extraDiskSizes  map[string]*extraDiskSize
	sizeMetricsDone chan struct{}
	closeOnce       sync.Once
	closeErr        error

	// commitBarrier lets PauseCommits/PauseCommitsContext hold off every
	// in-flight and new read-write Txn that opens a metadata write
	// transaction, without a full quiesce, so database/lifecycle.Snapshot
	// can back up the blob and metadata stores and NewReadSnapshotContext
	// can open both read views as of the same logical commit boundary. Only
	// Txns holding the metadata store's single write
	// connection participate (see acquireCommitBarrier) — a blob-only Txn
	// never touches that connection, so it does not take part. Txn construction holds the
	// read side (many concurrent read-write Txns proceed normally);
	// PauseCommits/PauseCommitsContext hold the write side.
	//
	// A cancellableBarrier, not a plain sync.RWMutex: PauseCommitsContext
	// needs to be able to fully abandon a queued exclusive-acquire attempt
	// when its ctx is cancelled, which sync.RWMutex cannot do (see that
	// type's doc comment for why a bare "stop waiting on the result"
	// workaround still leaves new read-write Txns blocked behind a
	// phantom queued writer). Its zero value is directly usable, same as
	// the sync.RWMutex it replaces, so no constructor change is needed.
	commitBarrier cancellableBarrier

	// commitPhase covers only the commit step of a Txn that holds the shared
	// side of commitBarrier: both store commits. NewReadSnapshotContext takes its exclusive side instead of
	// commitBarrier's, because a consistent pair of read views needs only that
	// no commit lands between opening them. Uncommitted writes are invisible to
	// both views, so waiting for every open read-write Txn to finish -- a
	// block-apply chunk, an epoch-boundary job -- delayed snapshot opens by
	// that transaction's whole duration without making them any more
	// consistent.
	commitPhase cancellableBarrier

	// readSnapshotAdmission bounds coordinated snapshots for their full
	// lifetime. Without this gate, snapshots can hold every read connection
	// either while queued on the barrier or while streaming a client-paced
	// response, starving rollback paths that need a read connection to finish.
	readSnapshotAdmission     chan struct{}
	readSnapshotAdmissionOnce sync.Once

	// destructiveTransitionBarrier prevents a coordinated read or lifecycle
	// snapshot from opening while one logical rollback spans multiple physical
	// transactions. Primary-chain rollback deletes block blobs first, then the
	// ledger truncates metadata in a combined transaction; neither physical
	// transaction can safely stand alone as a snapshot boundary. Snapshot
	// construction holds the shared side before taking commitBarrier, while
	// BeginDestructiveTransition holds the exclusive side across the whole
	// logical rollback. Ordinary writes and blob-only cleanup do not take this
	// barrier, preserving their existing concurrency and avoiding nested-write
	// deadlocks.
	destructiveTransitionBarrier cancellableBarrier

	// destructiveTransitionEpoch counts the edges of destructive transitions:
	// it is incremented when one begins and again when it finishes, so it is
	// odd while one runs and changes across any that overlapped an interval.
	// Read snapshots sample it while they hold the shared side of the barrier,
	// where it is even (see Txn.CheckNoDestructiveTransition).
	destructiveTransitionEpoch atomic.Uint64

	// utxoAsOfReads are the paged as-of UTxO reads in progress, which a
	// UTxO rollback below their slot marks disturbed (see noteUtxoRollback).
	utxoAsOfReadsMu sync.Mutex
	utxoAsOfReads   map[*utxoAsOfRead]struct{}
}

func (d *Database) acquireReadSnapshotAdmission(
	ctx context.Context,
	limit int,
) error {
	if limit < 1 {
		limit = 1
	}
	d.readSnapshotAdmissionOnce.Do(func() {
		d.readSnapshotAdmission = make(chan struct{}, limit)
		for range limit {
			d.readSnapshotAdmission <- struct{}{}
		}
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.readSnapshotAdmission:
		return nil
	}
}

func (d *Database) releaseReadSnapshotAdmission() {
	d.readSnapshotAdmission <- struct{}{}
}

// PauseCommits first waits for any multi-transaction destructive transition,
// then blocks until every currently open read-write Txn that participates in
// the commit barrier (see acquireCommitBarrier) has reached Commit, Rollback,
// or Release — not merely until one already inside its Commit call finishes,
// but until every such Txn opened before this call, however far along it
// currently is, concludes one way or another. It then blocks any new one from
// being constructed until the returned resume func is called. Already-open
// reads remain usable, and this is not a quiesce — nothing is torn down and no
// peers are disconnected. New read-write Txn construction and other callers
// capturing an exclusive commit boundary block briefly.
//
// database/lifecycle.Snapshot uses this to bracket its blob and metadata
// backup calls: each backup is independently consistent as of whenever it
// runs, but a commit landing between the two would leave one store's backup
// a commit ahead of the other's. NewReadSnapshotContext brackets opening
// its two read views with the narrower pauseCommitPhaseContext. The
// destructive-transition shared hold also prevents either snapshot type from
// opening in the gap between a blob-only primary-chain truncation and its
// later ledger metadata rollback. Together the two barriers keep both stores
// at one logical boundary.
func (d *Database) PauseCommits() (resume func()) {
	d.destructiveTransitionBarrier.RLock()
	token := d.commitBarrier.Lock()
	return func() {
		d.commitBarrier.Unlock(token)
		d.destructiveTransitionBarrier.RUnlock()
	}
}

// PauseCommitsContext is PauseCommits, but the wait for the barrier can
// be abandoned via ctx: if a long-running write transaction is currently
// open, acquiring the exclusive side can block for as long as that
// transaction takes to commit, and plain PauseCommits gives callers such as
// lifecycle.Snapshot and NewReadSnapshotContext no way to give up on that wait
// if their own operation is cancelled.
//
// If ctx is cancelled before the barrier is acquired, this returns
// ctx.Err() and a nil resume, having fully withdrawn its claim on the
// barrier: unlike a plain sync.RWMutex (which has no cancellable Lock and
// so would leave an abandoned Lock() call queued, blocking every new
// read-write Txn behind it via writer preference until whatever it was
// waiting on eventually releases — see cancellableBarrier's doc comment),
// a cancelled wait here does not stall anything else.
func (d *Database) PauseCommitsContext(
	ctx context.Context,
) (resume func(), err error) {
	if err := d.destructiveTransitionBarrier.RLockContext(ctx); err != nil {
		return nil, err
	}
	token, err := d.commitBarrier.LockContext(ctx)
	if err != nil {
		d.destructiveTransitionBarrier.RUnlock()
		return nil, err
	}
	return func() {
		d.commitBarrier.Unlock(token)
		d.destructiveTransitionBarrier.RUnlock()
	}, nil
}

// holdCommitPhase takes the commit phase's shared side for one Txn.Commit.
// The wait is bounded by a snapshot opening its two views, and a commit that
// has begun is not abandoned, so it takes no context.
//
//nolint:contextcheck // Txn.Commit has no context, and must not be cancelled midway.
func (d *Database) holdCommitPhase() {
	d.commitPhase.RLock()
}

// pauseCommitPhaseContext waits for any multi-transaction destructive
// transition and any commit in progress, then blocks new commits (not new
// read-write Txns) until the returned resume func is called. Read snapshots
// use it; database/lifecycle.Snapshot needs PauseCommits, whose backups
// contend for the write connection an open read-write Txn holds.
func (d *Database) pauseCommitPhaseContext(
	ctx context.Context,
) (resume func(), err error) {
	if err := d.destructiveTransitionBarrier.RLockContext(ctx); err != nil {
		return nil, err
	}
	token, err := d.commitPhase.LockContext(ctx)
	if err != nil {
		d.destructiveTransitionBarrier.RUnlock()
		return nil, err
	}
	return func() {
		d.commitPhase.Unlock(token)
		d.destructiveTransitionBarrier.RUnlock()
	}, nil
}

// BeginDestructiveTransition prevents coordinated read and lifecycle snapshots
// from opening while a logical destructive update spans multiple physical
// transactions. The returned finish function must be called exactly once after
// both the blob deletion and corresponding metadata rollback have completed.
// This operation is non-nesting: a nested call blocks until the outer
// transition finishes, but the outer finish function cannot run until the
// nested call returns. Call it only for the outermost logical transition.
//
// The transition barrier is deliberately separate from commitBarrier. A
// rollback must open a normal combined write transaction after its blob-only
// chain deletion, so taking commitBarrier exclusively for the whole operation
// would deadlock that nested write. Ordinary blob-only transactions do not take
// either barrier and remain safe for helpers such as deleteUtxoBlobs that open
// one beneath an existing combined write.
//
//nolint:contextcheck // Preserve the public context-free compatibility method.
func (d *Database) BeginDestructiveTransition() (finish func()) {
	finish, _ = d.BeginDestructiveTransitionContext(context.Background())
	return finish
}

// BeginDestructiveTransitionContext prevents coordinated read and lifecycle
// snapshots from opening while a destructive update spans multiple physical
// transactions. ctx can cancel a wait before the transition starts.
func (d *Database) BeginDestructiveTransitionContext(
	ctx context.Context,
) (finish func(), err error) {
	token, err := d.destructiveTransitionBarrier.LockContext(ctx)
	if err != nil {
		return nil, err
	}
	d.destructiveTransitionEpoch.Add(1)
	return func() {
		d.destructiveTransitionEpoch.Add(1)
		d.destructiveTransitionBarrier.Unlock(token)
	}, nil
}

// Config returns the config object used for the database instance
func (d *Database) Config() *Config {
	return d.config
}

// DataDir returns the path to the data directory used for storage
func (d *Database) DataDir() string {
	return d.config.DataDir
}

// Logger returns the logger instance
func (d *Database) Logger() *slog.Logger {
	return d.config.Logger
}

// Metadata returns the underlying metadata store instance
func (d *Database) Metadata() metadata.MetadataStore {
	return d.metadata
}

// The accessors below hand out the metadata store narrowed to one storage
// domain. Facade methods go through the accessor for the domain they touch
// rather than through d.metadata, so the compiler -- not review -- is what
// keeps a UTxO method from reaching into governance state. A facade method
// that genuinely spans two domains calls both accessors, which also makes
// that span visible at the call site instead of hiding it behind the full
// surface. d.metadata itself remains for the domains not yet extracted.

// certificateStore narrows to on-chain certificates.
func (d *Database) certificateStore() metadata.CertificateStore {
	return d.metadata
}

// epochStore narrows to the epoch table.
func (d *Database) epochStore() metadata.EpochStore {
	return d.metadata
}

// governanceStore narrows to the Conway governance surface.
func (d *Database) governanceStore() metadata.GovernanceStore {
	return d.metadata
}

// stakeSnapshotStore narrows to epoch-boundary stake snapshots.
func (d *Database) stakeSnapshotStore() metadata.StakeSnapshotStore {
	return d.metadata
}

// transactionStore narrows to chain transactions. Note this is not
// TxnStore: see the interface doc comments.
func (d *Database) transactionStore() metadata.TransactionStore {
	return d.metadata
}

// utxoStore narrows to the UTxO set.
func (d *Database) utxoStore() metadata.UtxoStore {
	return d.metadata
}

// Transaction starts a new database transaction and returns a handle to it.
// ctx bounds the metadata transaction's statements.
func (d *Database) Transaction(ctx context.Context, readWrite bool) *Txn {
	return NewTxn(ctx, d, readWrite)
}

// TransactionContext starts a transaction whose metadata queries observe
// context cancellation.
func (d *Database) TransactionContext(
	ctx context.Context,
	readWrite bool,
) *Txn {
	return NewTxnContext(ctx, d, readWrite)
}

// BlobTxn starts a new blob-only database transaction and returns a handle to it
func (d *Database) BlobTxn(readWrite bool) *Txn {
	return NewBlobOnlyTxn(d, readWrite)
}

// BlockBlobTxn starts a blob-only write transaction serialized with other
// block inventory mutations. The lock is acquired before the backend
// transaction opens so snapshot-based stores cannot observe a stale inventory.
func (d *Database) BlockBlobTxn() *Txn {
	return newBlobOnlyTxn(d, true, blockMutationSerialized)
}

// BlockBatchTxn starts a blob-only block transaction serialized with other
// block inventory mutations. A batch updates one shared inventory record, so
// it must see the preceding batch's committed value regardless of whether the
// backend detects write conflicts.
func (d *Database) BlockBatchTxn() *Txn {
	return newBlobOnlyTxn(d, true, blockMutationSerialized)
}

// BlockBatchTxnContext starts a serialized blob-only block transaction. ctx
// can cancel inventory admission before the backend transaction opens.
func (d *Database) BlockBatchTxnContext(ctx context.Context) (*Txn, error) {
	return newBlobOnlyTxnContext(ctx, d, true, blockMutationSerialized)
}

// BlockTransaction starts a coordinated write transaction serialized with
// other block inventory mutations. ctx bounds its metadata statements.
func (d *Database) BlockTransaction(ctx context.Context) *Txn {
	return newDatabaseTxn(ctx, d, true, blockMutationSerialized)
}

// BlockBatchTransaction starts a coordinated block transaction serialized
// with other block inventory mutations. The lock is acquired before either
// backend transaction opens so the batch reads the latest inventory value.
func (d *Database) BlockBatchTransaction(ctx context.Context) *Txn {
	return newDatabaseTxn(ctx, d, true, blockMutationSerialized)
}

// BlockBatchTransactionContext starts a serialized coordinated block
// transaction. ctx can cancel commit-barrier or inventory admission before
// either backend transaction opens.
func (d *Database) BlockBatchTransactionContext(
	ctx context.Context,
) (*Txn, error) {
	ctx = nonNilContext(ctx)
	return newDatabaseTxnContext(
		ctx,
		ctx,
		d,
		true,
		blockMutationSerialized,
	)
}

// MetadataTxn starts a new metadata-only database transaction and returns a
// handle to it. ctx bounds the transaction's statements.
func (d *Database) MetadataTxn(ctx context.Context, readWrite bool) *Txn {
	return NewMetadataOnlyTxn(ctx, d, readWrite)
}

// StagedTxn starts a transaction that holds no metadata write connection and
// commits only what is staged on it for another store. See NewStagedTxn.
func (d *Database) StagedTxn(ctx context.Context) *Txn {
	return NewStagedTxn(ctx, d)
}

// withMetadataWriteTxn runs fn in txn, or owns a metadata write transaction
// when txn is nil. Callers keep ownership of transactions they provide.
//
// An owned transaction runs through Txn.Do, so a panic inside fn is recovered,
// rolled back and returned as ErrTxnPanic. The hand-rolled owned-transaction
// blocks this replaced let the panic propagate past their deferred rollback,
// so this is a behavior change for every method that adopts it.
func (d *Database) withMetadataWriteTxn(
	ctx context.Context,
	txn *Txn,
	fn func(*Txn) error,
) error {
	if txn != nil {
		return fn(txn)
	}
	return d.MetadataTxn(ctx, true).Do(fn)
}

// Close cleans up the database connections
func (d *Database) Close() error {
	d.closeOnce.Do(func() {
		// Stop the metrics goroutine if running
		if d.sizeMetricsStop != nil {
			close(d.sizeMetricsStop)
			<-d.sizeMetricsDone
		}
		if rt := d.immutable; rt != nil {
			rt.mu.Lock()
			rt.dropStore()
			rt.mu.Unlock()
		}
		d.closeErr = d.closeLeiosDB()
	})
	return d.closeErr
}

// isIndexer reports whether d is an IndexerDB. A Database built without a
// Config is the ledger's.
func (d *Database) isIndexer() bool {
	return d.config != nil && d.config.Role == RoleIndexer
}

// IsIndexer reports whether d is an IndexerDB, whose metadata tip row its own
// writer owns, and not the ledger's database.
func (d *Database) IsIndexer() bool { return d.isIndexer() }

func (d *Database) init(ctx context.Context) error {
	if d.logger == nil {
		// Create logger to throw away logs
		// We do this so we don't have to add guards around every log operation
		d.logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if err := d.settleLedgerNodeSettings(ctx); err != nil {
		return err
	}
	if err := d.movePairedChainStateToBlockStore(ctx); err != nil {
		return fmt.Errorf("move chain state to the block store: %w", err)
	}
	// Check immutable settings have not changed since initial sync
	if err := d.CheckNodeSettings(ctx); err != nil {
		return err
	}
	if d.config.IndexerProfile != "" {
		return nil
	}
	// The API indexes live only in an IndexerDB's metadata store; the ledger's
	// database keeps none, whatever its storage mode.
	if !d.isIndexer() {
		return nil
	}
	if d.config.StorageMode == types.StorageModeAPI {
		rebuilder, ok := d.metadata.(metadata.AddressTransactionIndexRebuilder)
		if !ok {
			return errors.New(
				"API metadata store cannot rebuild typed address transaction history",
			)
		}
		if err := rebuilder.RebuildAddressTransactionIndex(
			ctx,
			d.rebuildAddressTransaction,
		); err != nil {
			return fmt.Errorf("rebuild typed address transaction history: %w", err)
		}
	}
	if err := d.backfillUtxoAddresses(ctx); err != nil {
		return fmt.Errorf("backfill UTxO addresses: %w", err)
	}
	return nil
}

// New creates a database over injected stores. The caller owns the store
// lifecycle and must keep both stores alive until Database.Close returns.
func New(
	ctx context.Context,
	config *Config,
	stores Stores,
) (*Database, error) {
	ctx = nonNilContext(ctx)
	if config == nil {
		config = DefaultConfig
	}
	// Create a copy of the config to avoid mutating the original
	cfgVal := *config
	configCopy := &cfgVal
	if configCopy.StorageMode == "" {
		configCopy.StorageMode = types.StorageModeCore
	}
	if configCopy.Logger == nil {
		configCopy.Logger = slog.New(slog.DiscardHandler)
	}
	// Stores is an exported injection boundary, so reject a typed nil (an
	// interface wrapping a nil pointer) as well as an untyped nil; otherwise
	// the plain == nil check passes and the nil underlying store panics later
	// in init.
	if stores.Blob == nil || isNilStore(stores.Blob) {
		return nil, errors.New("blob store is required")
	}
	hasMetadata := stores.Metadata != nil && !isNilStore(stores.Metadata)
	switch {
	case configCopy.Role == "" && hasMetadata:
		return nil, errors.New(
			"the ledger's database keeps no metadata store",
		)
	case configCopy.Role != "" && !hasMetadata:
		return nil, errors.New("metadata store is required")
	case !hasMetadata:
		stores.Metadata = nil
	}
	if stores.Immutable != nil && isNilStore(stores.Immutable) {
		return nil, errors.New("immutable store must not be a typed nil")
	}
	db := &Database{
		blobRef:     newBlobStoreRef(stores.Blob),
		metadata:    stores.Metadata,
		immutableDB: stores.Immutable,
		logger:      configCopy.Logger,
		config:      configCopy,
	}
	if stores.Leios != nil && !isNilStore(stores.Leios) {
		db.leios.store = stores.Leios
	}
	if stores.LeiosPeer != nil {
		db.leios.peer = stores.LeiosPeer
	}
	// Initialize the tiered CBOR cache
	db.cborCache = NewTieredCborCache(configCopy.CacheConfig, db)
	db.cborCache.SetLogger(configCopy.Logger)
	if setter, ok := db.metadata.(types.PayloadResolverSetter); ok {
		setter.SetPayloadResolver(db)
	}
	// Register cache metrics if prometheus registry is available
	if configCopy.PromRegistry != nil {
		db.cborCache.Metrics().Register(configCopy.PromRegistry)
		if err := RegisterBlockByHashMetrics(configCopy.PromRegistry); err != nil {
			configCopy.Logger.Warn(
				"failed to register block-hash index metrics",
				"error", err,
			)
		}
		if err := db.cborCache.RegisterCASMetrics(configCopy.PromRegistry); err != nil {
			configCopy.Logger.Warn(
				"failed to register hot cache CAS metrics",
				"error", err,
			)
		}
		if err := RegisterBlobOrphanMetrics(configCopy.PromRegistry); err != nil {
			configCopy.Logger.Warn(
				"failed to register blob orphan metrics",
				"error", err,
			)
		}
		if err := RegisterTruncateMetrics(configCopy.PromRegistry); err != nil {
			configCopy.Logger.Warn(
				"failed to register rollback truncation metrics",
				"error", err,
			)
		}
	}
	// Register database size metrics
	if configCopy.PromRegistry != nil {
		blobSizeGauge := prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "dingo_database_size_bytes",
			Help:        "on-disk size of the database in bytes",
			ConstLabels: prometheus.Labels{"store": "blob"},
		})
		metadataSizeGauge := prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "dingo_database_size_bytes",
			Help:        "on-disk size of the database in bytes",
			ConstLabels: prometheus.Labels{"store": "metadata"},
		})
		if err := configCopy.PromRegistry.Register(blobSizeGauge); err != nil {
			if are, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
				blobSizeGauge = are.ExistingCollector.(prometheus.Gauge)
			}
		}
		if err := configCopy.PromRegistry.Register(metadataSizeGauge); err != nil {
			if are, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
				metadataSizeGauge = are.ExistingCollector.(prometheus.Gauge)
			}
		}

		db.sizeMetricsStop = make(chan struct{})
		db.sizeMetricsDone = make(chan struct{})
		go func() {
			defer close(db.sizeMetricsDone)
			ticker := time.NewTicker(60 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-db.sizeMetricsStop:
					return
				case <-ticker.C:
					// Pin rather than reading the field: this loop
					// outlives any SetBlobStore call (it starts here,
					// inside New, and node.go/node_lifecycle.go replace
					// the store afterwards), so it must both read the
					// reference under the lock and keep the store it
					// sampled alive for the duration of the DiskSize
					// call.
					func() {
						store, release := db.PinBlob()
						defer release()
						if store == nil {
							return
						}
						if size, err := store.DiskSize(); err == nil {
							blobSizeGauge.Set(float64(size))
						}
					}()
					if db.metadata != nil {
						if size, err := db.metadata.DiskSize(); err == nil {
							metadataSizeGauge.Set(float64(size))
						}
					}
					db.sampleExtraDiskSizes()
				}
			}
		}()
	}
	if err := db.settleLedgerStore(); err != nil {
		return db, err
	}
	// The marker-resolving read path goes in before anything reads a block.
	if err := db.initImmutable(); err != nil {
		return db, err
	}
	// An IndexerDB reads blocks through the ledger database and keeps no
	// ImmutableDB of its own.
	if !db.isIndexer() {
		db.RegisterDiskSizeSource("immutable", db.immutableDiskSize)
	}
	if err := db.init(ctx); err != nil {
		// Database is available for recovery, so return it with error
		return db, err
	}
	if err := db.recordImmutableState(); err != nil {
		return db, err
	}
	if err := db.EnsureBlockInventory(); err != nil {
		return db, err
	}
	return db, nil
}

// StorageMode returns the configured storage mode ("core" or "api").
func (d *Database) StorageMode() string {
	return d.config.StorageMode
}

// CborCache returns the tiered CBOR cache for accessing cached CBOR data.
// This can be used for metrics registration or direct cache access.
func (d *Database) CborCache() *TieredCborCache {
	return d.cborCache
}
