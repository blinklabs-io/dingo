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

package badger

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/database/internal/badgermem"
	"github.com/blinklabs-io/dingo/database/internal/dirlock"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/diskspace"
	"github.com/blinklabs-io/gouroboros/cbor"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	badger "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/prometheus/client_golang/prometheus"
)

// badgerEntryOverhead is what badger charges a staged entry on top of its key
// and value bytes: the 2 meta bytes Entry.estimateSizeAndSetThreshold adds
// and the 10 bytes Txn.checkSize adds for the key's version suffix.
const badgerEntryOverhead = 12

// badgerValuePointerSize is what badger charges instead of the value bytes
// once a value reaches the value threshold and is stored in the value log.
const badgerValuePointerSize = 12

// badgerTxnBaseEntries and badgerTxnBaseBytes are what badger charges a
// transaction the moment it is created: DB.newTransaction starts count at 1
// and size at len("!badger!txn")+10, holding room for the end-of-entries
// marker it appends at commit. A budget computed from zero would be one
// entry too generous.
const (
	badgerTxnBaseEntries = 1
	badgerTxnBaseBytes   = len("!badger!txn") + 10
)

// badgerTxn wraps a badger transaction and implements types.Txn
type badgerTxn struct {
	store    *BlobStoreBadger
	tx       *badger.Txn
	finished bool
	// stagedEntries and stagedBytes mirror the count and size badger's own
	// Txn.checkSize accumulates for this transaction. badger keeps those
	// counters unexported and offers no accessor, so charging every
	// mutation the same amount as it is issued is the only way
	// RemainingTxnEntries can report what is left. They are atomic because
	// a transaction handed out as a types.Txn may be read from a goroutine
	// other than the one that staged the writes.
	stagedEntries atomic.Int64
	stagedBytes   atomic.Int64
}

func newBadgerTxn(store *BlobStoreBadger, tx *badger.Txn) *badgerTxn {
	txn := &badgerTxn{store: store, tx: tx}
	txn.stagedEntries.Store(badgerTxnBaseEntries)
	txn.stagedBytes.Store(int64(badgerTxnBaseBytes))
	return txn
}

// set stages a write and charges it against the transaction's budget.
// Everything in this package that mutates through a badgerTxn goes through
// set or delete, so the counters stay in step with badger's own.
func (t *badgerTxn) set(key, val []byte) error {
	if err := t.tx.Set(key, val); err != nil {
		return err
	}
	t.charge(len(key), len(val))
	return nil
}

// delete stages a deletion and charges it against the transaction's budget.
// A deletion is a staged entry like any other -- it carries no value, but it
// occupies a slot in the entry count and its key counts toward the byte
// budget.
func (t *badgerTxn) delete(key []byte) error {
	if err := t.tx.Delete(key); err != nil {
		return err
	}
	t.charge(len(key), 0)
	return nil
}

func (t *badgerTxn) charge(keyLen, valLen int) {
	t.stagedEntries.Add(1)
	t.stagedBytes.Add(
		badgerEntrySize(keyLen, valLen, t.store.valueThreshold),
	)
}

// badgerEntrySize is what Txn.checkSize charges for one entry: the estimate
// from Entry.estimateSizeAndSetThreshold plus checkSize's own per-entry
// version allowance. A value at or above the value threshold lives in the
// value log, so badger charges a pointer for it rather than its bytes.
func badgerEntrySize(keyLen, valLen int, valueThreshold int64) int64 {
	if int64(valLen) < valueThreshold {
		return int64(keyLen) + int64(valLen) + badgerEntryOverhead
	}
	return int64(keyLen) + badgerValuePointerSize + badgerEntryOverhead
}

// RemainingTxnEntries implements blob.TxnBudget. See that interface for why
// a caller staging a bulk delete has to ask.
func (d *BlobStoreBadger) RemainingTxnEntries(
	txn types.Txn,
	entryBytes int,
) (int, bool) {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return 0, false
	}
	db := d.DB()
	if db == nil {
		return 0, false
	}
	// checkSize rejects the entry that would *reach* either limit, so the
	// last entry this transaction can still accept is one below each.
	byCount := db.MaxBatchCount() - 1 - badgerTxn.stagedEntries.Load()
	// An entry never costs less than its overhead, so a zero or negative
	// entryBytes cannot make the byte budget look unlimited.
	perEntry := max(int64(entryBytes), 0) + badgerEntryOverhead
	byBytes := (db.MaxBatchSize() - 1 - badgerTxn.stagedBytes.Load()) /
		perEntry
	remaining := max(min(byCount, byBytes), 0)
	// Clamped so the conversion cannot wrap on a 32-bit platform.
	remaining = min(remaining, math.MaxInt)
	return int(remaining), true
}

// validateTxn validates a types.Txn for this BlobStore and returns the
// underlying *badgerTxn if valid.
func (d *BlobStoreBadger) validateTxn(txn types.Txn) (*badgerTxn, error) {
	if txn == nil {
		return nil, types.ErrNilTxn
	}
	badgerTxn, ok := txn.(*badgerTxn)
	if !ok {
		return nil, types.ErrTxnWrongType
	}
	if badgerTxn.store != d {
		return nil, errors.New("transaction from different store")
	}
	if err := badgerTxn.validateTxn(); err != nil {
		return nil, err
	}
	return badgerTxn, nil
}

// validateTxn checks if the transaction is still valid for use
func (t *badgerTxn) validateTxn() error {
	if t.finished {
		return errors.New("transaction already finished")
	}
	if t.tx == nil {
		return types.ErrBlobStoreUnavailable
	}
	return nil
}

func (t *badgerTxn) Commit() error {
	if t.finished {
		return nil
	}
	if t.tx == nil {
		t.finished = true
		return nil
	}
	// Reclaim blocks badger's write path for a moment, and a commit that
	// reaches it then fails with ErrBlockedWrites. The gate keeps commits
	// out of that window. The free space is checked once the gate is held,
	// since a reclaim the commit waited on may have written meanwhile.
	t.store.commitGate.RLock()
	if t.stagedEntries.Load() > badgerTxnBaseEntries {
		if err := t.store.checkDiskSpace(); err != nil {
			t.store.commitGate.RUnlock()
			t.tx.Discard()
			t.finished = true
			return err
		}
	}
	err := t.tx.Commit()
	t.store.commitGate.RUnlock()
	if err != nil {
		return err
	}
	t.finished = true
	return nil
}

func (t *badgerTxn) Rollback() error {
	if t.finished {
		return nil
	}
	if t.tx != nil {
		t.tx.Discard()
	}
	t.finished = true
	return nil
}

func (d *BlobStoreBadger) SetLogger(logger *slog.Logger) {
	if logger == nil {
		d.logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
		return
	}
	d.logger = logger
}

type badgerIterator struct {
	iter *badger.Iterator
}

func (it *badgerIterator) Rewind()            { it.iter.Rewind() }
func (it *badgerIterator) Seek(prefix []byte) { it.iter.Seek(prefix) }

func (it *badgerIterator) Valid() bool { return it.iter.Valid() }

func (it *badgerIterator) ValidForPrefix(
	p []byte,
) bool {
	return it.iter.ValidForPrefix(p)
}
func (it *badgerIterator) Next() { it.iter.Next() }

func (it *badgerIterator) Item() types.BlobItem {
	item := it.iter.Item()
	if item == nil {
		return nil
	}
	return &badgerItem{item: item}
}
func (it *badgerIterator) Close()     { it.iter.Close() }
func (it *badgerIterator) Err() error { return nil }

type errorIterator struct {
	err error
}

func (it *errorIterator) Rewind()                      {}
func (it *errorIterator) Seek(prefix []byte)           {}
func (it *errorIterator) Valid() bool                  { return false }
func (it *errorIterator) ValidForPrefix(p []byte) bool { return false }
func (it *errorIterator) Next()                        {}
func (it *errorIterator) Item() types.BlobItem         { return nil }
func (it *errorIterator) Close()                       {}
func (it *errorIterator) Err() error                   { return it.err }

type badgerItem struct {
	item *badger.Item
}

func buildBlockBlobKey(dst []byte, slot uint64, hash []byte) {
	copy(dst, types.BlockBlobKeyPrefix)
	binary.BigEndian.PutUint64(
		dst[len(types.BlockBlobKeyPrefix):len(types.BlockBlobKeyPrefix)+8],
		slot,
	)
	copy(dst[len(types.BlockBlobKeyPrefix)+8:], hash)
}

func buildBlockBlobIndexKey(dst []byte, blockNumber uint64) {
	copy(dst, types.BlockBlobIndexKeyPrefix)
	binary.BigEndian.PutUint64(
		dst[len(types.BlockBlobIndexKeyPrefix):],
		blockNumber,
	)
}

func buildBlockBlobMetadataKey(dst []byte, baseKey []byte) {
	copy(dst, baseKey)
	copy(dst[len(baseKey):], types.BlockBlobMetadataKeySuffix)
}

// marshalBlockMetadataInto and unmarshalBlockMetadata delegate to
// database/types. The encoding is not private to this plugin: the value
// sits at a shared BlockBlobMetadataKey that generic database code reads
// directly, and which of the two encodings is there depends on the
// writing node's configuration, so the codec has to be shared with every
// reader.
func marshalBlockMetadataInto(
	dst []byte,
	metadata types.BlockMetadata,
) error {
	return types.MarshalBlockMetadataInto(dst, metadata)
}

func unmarshalBlockMetadata(data []byte) (types.BlockMetadata, error) {
	return types.UnmarshalBlockMetadata(data)
}

func (i *badgerItem) Key() []byte {
	return i.item.KeyCopy(nil)
}

func (i *badgerItem) ValueCopy(dst []byte) ([]byte, error) {
	val, err := i.item.ValueCopy(dst)
	if err != nil {
		return nil, err
	}
	if !types.IsBlockTombstone(val) {
		return val, nil
	}
	// The expiry marker only appears at fully-formed bp keys; parse the
	// key we just emitted to attach (slot, hash) to the typed error.
	// The plugin owns this key format end-to-end so the parse is safe.
	slot, hash, parseErr := types.ParseBlockBlobKey(i.item.KeyCopy(nil))
	if parseErr != nil {
		return nil, fmt.Errorf(
			"history expiry marker at unexpected key shape: %w",
			parseErr,
		)
	}
	return nil, &types.HistoryExpiredError{Slot: slot, Hash: hash}
}

// BlobStoreBadger stores all data in badger. Data may not be persisted
type BlobStoreBadger struct {
	promRegistry  prometheus.Registerer
	db            *badger.DB
	logger        *slog.Logger
	gcTicker      *time.Ticker
	gcStopCh      chan struct{}
	runValueLogGC func(float64) error
	// gcWaitHook, when set, is called by CloseContext's cleanup in place of
	// waiting for value-log GC directly and must call wait. A test uses it to
	// observe that the cleanup is waiting on GC before it closes Badger.
	gcWaitHook func(wait func())
	dataDir    string
	// subdir names the directory under dataDir that holds the badger files.
	// Empty selects "blob".
	subdir               string
	gcWg                 sync.WaitGroup
	commitGate           sync.RWMutex
	gcMetrics            *badgerGCMetrics
	closeOnce            sync.Once
	closeDone            chan struct{}
	closeErr             error
	blockCacheSize       uint64
	indexCacheSize       uint64
	valueLogFileSize     int64
	memTableSize         int64
	inMemoryMemTableSize int64
	valueThreshold       int64
	// availableBytes reports the free space of a directory, and onDiskFull,
	// when set, is told once that the store has stopped writing because
	// diskFull holds the reason.
	availableBytes       func(string) (uint64, error)
	onDiskFull           func(error)
	diskFull             atomic.Pointer[error]
	diskStopCh           chan struct{}
	compactBlockMetadata bool
	compressionEnabled   bool
	compressionLevel     int
	gcEnabled            bool
	gcInterval           time.Duration
	gcDiscardRatio       float64
	deferOpen            bool // when true, Badger is opened in Start() not New()
	// reclaimSince is the read timestamp of the last ReclaimSpace that
	// measured or flattened the store, or 0 before one has: ReclaimSpace
	// measures only the versions written after it, and adds reclaimCarried,
	// the superseded bytes measured before it and not yet freed.
	reclaimSince atomic.Uint64
	// reclaimMu serialises ReclaimSpace and guards reclaimCarried.
	reclaimMu      sync.Mutex
	reclaimCarried int64
}

// DetectsWriteConflicts reports that Badger rejects a transaction when a key
// in its read set was changed after the transaction opened.
func (*BlobStoreBadger) DetectsWriteConflicts() bool {
	return true
}

// New creates a new database. When deferOpen is set (via WithDeferOpen),
// Badger is not opened until Start() is called, allowing an injected
// logger (via SetLogger) to be used for Badger's startup logging.
func New(opts ...BlobStoreBadgerOptionFunc) (*BlobStoreBadger, error) {
	db := &BlobStoreBadger{
		// Set defaults
		gcEnabled:          true, // Enable GC by default for disk-backed stores
		compressionEnabled: true, // ZSTD compression by default
		compressionLevel:   DefaultCompressionLevel,
		blockCacheSize:     DefaultBlockCacheSize,
		indexCacheSize:     DefaultIndexCacheSize,
		valueLogFileSize: badgermem.DefaultFileSize(
			strconv.IntSize,
			DefaultValueLogFileSize,
		),
		memTableSize: badgermem.DefaultFileSize(
			strconv.IntSize,
			DefaultMemTableSize,
		),
		valueThreshold: int64(DefaultValueThreshold),
		gcInterval:     DefaultGCInterval,
		gcDiscardRatio: DefaultGCDiscardRatio,
		closeDone:      make(chan struct{}),
		availableBytes: diskspace.Available,
	}
	for _, opt := range opts {
		opt(db)
	}
	if db.gcInterval == 0 {
		db.gcInterval = DefaultGCInterval
	}
	if db.gcInterval < 0 {
		return nil, fmt.Errorf(
			"badger gc interval must not be negative: %s",
			db.gcInterval,
		)
	}
	// Badger rejects a discard ratio outside (0, 1), and NaN fails both
	// comparisons.
	if !(db.gcDiscardRatio > 0 && db.gcDiscardRatio < 1) {
		return nil, fmt.Errorf(
			"badger gc discard ratio must be between 0 and 1 exclusive: %v",
			db.gcDiscardRatio,
		)
	}
	// An in-memory store maps no files.
	if db.dataDir != "" {
		limit := badgermem.MaxFileSize(strconv.IntSize)
		if db.valueLogFileSize > limit {
			return nil, fmt.Errorf(
				"badger valueLogFileSize %d exceeds this platform's maximum of %d",
				db.valueLogFileSize, limit,
			)
		}
		if db.memTableSize > limit {
			return nil, fmt.Errorf(
				"badger memTableSize %d exceeds this platform's maximum of %d",
				db.memTableSize, limit,
			)
		}
	}
	if db.dataDir != "" && db.compressionEnabled && db.blockCacheSize == 0 {
		return nil, errors.New(
			"badger block cache size must be greater than zero when compression is enabled",
		)
	}
	if db.deferOpen {
		return db, nil
	}
	if err := db.open(); err != nil {
		return nil, fmt.Errorf("badger open: %w", err)
	}
	return db, nil
}

// storeSubdir is the directory under dataDir that holds this store's files.
func (db *BlobStoreBadger) storeSubdir() string {
	if db.subdir == "" {
		return "blob"
	}
	return db.subdir
}

// open initializes and opens the Badger database using the configured options.
func (db *BlobStoreBadger) open() error {
	var blobDb *badger.DB
	var err error

	if db.dataDir == "" {
		// No dataDir, use in-memory config
		badgerOpts := badger.DefaultOptions("").
			WithLogger(NewBadgerLogger(db.logger)).
			// The default INFO logging is a bit verbose
			WithLoggingLevel(badger.WARNING).
			WithInMemory(true).
			WithValueThreshold(db.valueThreshold).
			WithCompression(db.badgerCompression()).
			WithZSTDCompressionLevel(db.compressionLevel)
		if db.inMemoryMemTableSize > 0 {
			badgerOpts = badgerOpts.WithMemTableSize(db.inMemoryMemTableSize)
		}
		// Badger sizes the block cache's admission sketch from
		// BlockCacheSize when the store opens, tens of megabytes at its
		// 256 MiB default, and requires the cache only for compressed or
		// encrypted blocks. An uncompressed in-memory store already holds
		// its blocks in memory, and a process that opens thousands of
		// them, as a test binary does, keeps one sketch per store
		// reachable.
		if !db.compressionEnabled {
			badgerOpts = badgerOpts.WithBlockCacheSize(0)
		}
		blobDb, err = badger.Open(badgerOpts)
		if err != nil {
			return fmt.Errorf("badger open in-memory: %w", err)
		}
	} else {
		// Make sure that we can read data dir, and create if it doesn't exist
		if _, err := os.Stat(db.dataDir); err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("failed to read data dir: %w", err)
			}
			// Create data directory
			if err := os.MkdirAll(db.dataDir, 0o700); err != nil {
				return fmt.Errorf("failed to create data dir: %w", err)
			}
		}
		blobDir := filepath.Join(db.dataDir, db.storeSubdir())
		badgerOpts := badger.DefaultOptions(blobDir).
			WithLogger(NewBadgerLogger(db.logger)).
			WithLoggingLevel(badger.WARNING).
			WithBlockCacheSize(int64(db.blockCacheSize)). //nolint:gosec // blockCacheSize is controlled and reasonable
			WithIndexCacheSize(int64(db.indexCacheSize)). //nolint:gosec // indexCacheSize is controlled and reasonable
			WithValueLogFileSize(db.valueLogFileSize).
			WithMemTableSize(db.memTableSize).
			WithValueThreshold(db.valueThreshold).
			WithCompression(db.badgerCompression()).
			WithZSTDCompressionLevel(db.compressionLevel)
		var retried bool
		blobDb, retried, err = badgermem.Open(badgerOpts)
		if err != nil {
			return fmt.Errorf("badger open on-disk: %w", err)
		}
		// The store opens before init installs the discard logger.
		if retried && db.logger != nil {
			db.logger.Warn(
				"reopened badger store after an empty memtable file left by an interrupted shutdown",
				"dir", blobDir,
			)
		}
	}
	db.db = blobDb
	if err := db.init(); err != nil {
		return err
	}
	if db.dataDir != "" {
		db.logger.Info(
			"badger blob store opened",
			"component", "database",
			"block_cache_size_mb", db.blockCacheSize/(1024*1024),
			"index_cache_size_mb", db.indexCacheSize/(1024*1024),
			"data_dir", db.dataDir,
		)
	}
	return nil
}

func (db *BlobStoreBadger) badgerCompression() options.CompressionType {
	if db.compressionEnabled {
		return options.ZSTD
	}
	return options.None
}

func (d *BlobStoreBadger) init() error {
	if d.logger == nil {
		// Create logger to throw away logs
		// We do this so we don't have to add guards around every log operation
		d.logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	// Metrics are an explicitly injected shared dependency. Transient
	// database compositions (for example startup preflight checks) omit the
	// registry so opening and closing them cannot leave collectors behind in
	// the process-global registry.
	if d.promRegistry != nil {
		d.registerBlobMetrics()
	}
	if d.runValueLogGC == nil {
		d.runValueLogGC = d.DB().RunValueLogGC
	}
	// Configure GC
	if d.gcEnabled {
		d.gcTicker = time.NewTicker(d.gcInterval)
		d.gcStopCh = make(chan struct{})
		d.gcWg.Add(1)
		go d.blobGc(d.gcTicker.C, d.gcStopCh)
	}
	// Commits check the free space themselves. The watch also stops a node
	// whose disk another writer, such as the metadata store, has filled.
	if d.onDiskFull != nil && d.dataDir != "" {
		d.diskStopCh = make(chan struct{})
		d.gcWg.Add(1)
		go d.watchDiskSpace(d.diskStopCh)
	}
	return nil
}

// diskCheckInterval is how often an idle store checks its free space.
const diskCheckInterval = time.Second

func (d *BlobStoreBadger) watchDiskSpace(stop <-chan struct{}) {
	defer d.gcWg.Done()
	ticker := time.NewTicker(diskCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if d.checkDiskSpace() != nil {
				return
			}
		}
	}
}

// checkDiskSpace returns an error wrapping diskspace.ErrFull once the store's
// filesystem has fallen below its reserve. The refusal is permanent: freed
// space does not undo the shutdown the first one started.
func (d *BlobStoreBadger) checkDiskSpace() error {
	if d.dataDir == "" {
		return nil
	}
	if full := d.diskFull.Load(); full != nil {
		return *full
	}
	err := diskspace.Check(
		d.availableBytes,
		filepath.Join(d.dataDir, d.storeSubdir()),
		diskspace.Reserve(d.memTableSize),
	)
	if err == nil {
		return nil
	}
	if d.diskFull.CompareAndSwap(nil, &err) {
		d.logger.Error(
			"blob store stopped writing",
			"component", "database",
			"error", err,
		)
		if d.onDiskFull != nil {
			d.onDiskFull(err)
		}
	}
	return *d.diskFull.Load()
}

func (d *BlobStoreBadger) blobGc(
	ticks <-chan time.Time,
	stop <-chan struct{},
) {
	defer d.gcWg.Done()
	for {
		select {
		case <-ticks:
			select {
			case <-stop:
				return
			default:
			}
			if d.gcMetrics != nil {
				d.gcMetrics.consecutive.Set(0)
				d.gcMetrics.reclaimedBytes.Set(0)
			}
			// A value-log rewrite writes before it frees anything, so each
			// one needs the reserve free.
			for d.checkDiskSpace() == nil {
				var beforeSize int64
				sizeKnown := false
				if d.gcMetrics != nil {
					d.gcMetrics.attempts.Inc()
					lsm, vlog, sizeErr := d.onDiskSize()
					beforeSize, sizeKnown = lsm+vlog, sizeErr == nil
				}
				gcStarted := time.Now()
				err := d.runValueLogGC(d.gcDiscardRatio)
				if d.gcMetrics != nil {
					d.gcMetrics.duration.Observe(
						time.Since(gcStarted).Seconds(),
					)
				}
				if err != nil {
					if d.gcMetrics != nil {
						if errors.Is(err, badger.ErrNoRewrite) {
							d.gcMetrics.noRewrite.Inc()
						} else {
							d.gcMetrics.errors.Inc()
						}
					}
					// Log any actual errors
					if !errors.Is(err, badger.ErrNoRewrite) {
						d.logger.Warn(
							fmt.Sprintf("blob DB: GC failure: %s", err),
							"component", "database",
						)
					}
					break
				}
				if d.gcMetrics != nil {
					d.gcMetrics.successes.Inc()
					afterLSM, afterVlog, sizeErr := d.onDiskSize()
					if sizeErr == nil {
						d.gcMetrics.lsmBytes.Set(float64(afterLSM))
						d.gcMetrics.vlogBytes.Set(float64(afterVlog))
					}
					afterSize := afterLSM + afterVlog
					addReclaimedBytes(
						d.gcMetrics.reclaimedBytes,
						beforeSize,
						afterSize,
						sizeKnown && sizeErr == nil,
					)
					d.gcMetrics.consecutive.Inc()
					d.gcMetrics.lastSuccess.SetToCurrentTime()
				}
				// A successful rewrite normally starts another pass. Check the
				// stop signal first so shutdown bounds the cycle to the rewrite
				// that was already in flight.
				select {
				case <-stop:
					return
				default:
				}
			}
		case <-stop:
			return
		}
	}
}

func addReclaimedBytes(
	gauge prometheus.Gauge,
	before, after int64,
	sizesKnown bool,
) {
	if sizesKnown && before > after {
		gauge.Add(float64(before - after))
	}
}

// Start implements the plugin.Plugin interface. When the database was
// created with WithDeferOpen, Start opens Badger using the logger that
// was injected via SetLogger after construction.
func (d *BlobStoreBadger) Start() error {
	if d.deferOpen && d.db == nil {
		if err := d.open(); err != nil {
			return fmt.Errorf("badger deferred start: %w", err)
		}
	}
	return nil
}

// Stop implements the plugin.Plugin interface
func (d *BlobStoreBadger) Stop() error {
	return d.Close()
}

// Close gets the database handle from our BlobStore and closes it
func (d *BlobStoreBadger) Close() error {
	return d.CloseContext(context.Background())
}

// CloseContext stops background GC and closes the database. Badger does not
// expose cancellation for an in-flight value-log rewrite, so a deadline may
// return before cleanup finishes. The rewrite is allowed to drain and the
// database is then closed by the same one-time cleanup in the background.
func (d *BlobStoreBadger) CloseContext(ctx context.Context) error {
	d.closeOnce.Do(func() {
		if d.closeDone == nil {
			d.closeDone = make(chan struct{})
		}
		if d.gcTicker != nil {
			d.gcTicker.Stop()
		}
		if d.gcStopCh != nil {
			close(d.gcStopCh)
		}
		if d.diskStopCh != nil {
			close(d.diskStopCh)
		}
		go func() {
			d.waitForGC()
			if d.gcMetrics != nil && d.gcMetrics.cleanup != nil {
				d.gcMetrics.cleanup()
			}
			if db := d.DB(); db != nil {
				d.closeErr = db.Close()
				if d.closeErr == nil && d.dataDir != "" {
					lockDir := filepath.Join(d.dataDir, d.storeSubdir())
					if !dirlock.WaitRelease(
						lockDir, dirlock.ReleaseTimeout,
					) {
						d.logger.Warn(
							"badger directory lock still held after close",
							"component", "database",
							"dir", lockDir,
							"waited", dirlock.ReleaseTimeout,
						)
					}
				}
			}
			close(d.closeDone)
		}()
	})

	select {
	case <-d.closeDone:
		return d.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// waitForGC blocks until every value-log GC goroutine has exited.
func (d *BlobStoreBadger) waitForGC() {
	if d.gcWaitHook != nil {
		d.gcWaitHook(d.gcWg.Wait)
		return
	}
	d.gcWg.Wait()
}

// Closed returns a channel that is closed once CloseContext's background
// cleanup has actually finished -- GC has drained, the underlying
// badger.DB.Close() call has returned, and dirlock.WaitRelease has seen the
// on-disk directory lock free or given up after dirlock.ReleaseTimeout, logging
// a warning. CloseContext itself may return earlier,
// when its context's deadline expires before that cleanup completes (see its
// doc comment); a caller that needs to know the close is actually done, for
// example before reopening the same data directory, must wait on this channel
// rather than on CloseContext returning.
func (d *BlobStoreBadger) Closed() <-chan struct{} {
	return d.closeDone
}

// DB returns the database handle
func (d *BlobStoreBadger) DB() *badger.DB {
	return d.db
}

// DiskSize returns the on-disk size of the Badger database in bytes
// (LSM tree size + value log size).
func (d *BlobStoreBadger) DiskSize() (int64, error) {
	db := d.DB()
	if db == nil {
		return 0, nil
	}
	lsm, vlog := db.Size()
	return lsm + vlog, nil
}

// onDiskSize sums the LSM table and value-log files in the Badger directory.
// DB.Size reads counters Badger refreshes only at open and once a minute, so
// it cannot show what a single GC rewrite freed. In-memory stores report 0.
func (d *BlobStoreBadger) onDiskSize() (lsm, vlog int64, err error) {
	if d.dataDir == "" {
		return 0, 0, nil
	}
	entries, err := os.ReadDir(filepath.Join(d.dataDir, d.storeSubdir()))
	if err != nil {
		return 0, 0, fmt.Errorf("read badger dir: %w", err)
	}
	for _, entry := range entries {
		ext := filepath.Ext(entry.Name())
		if ext != ".sst" && ext != ".vlog" {
			continue
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			// GC or compaction removed the file after ReadDir listed it.
			continue
		}
		if err != nil {
			return 0, 0, fmt.Errorf("stat badger file: %w", err)
		}
		if ext == ".sst" {
			lsm += info.Size()
		} else {
			vlog += info.Size()
		}
	}
	return lsm, vlog, nil
}

// Sync flushes committed writes to disk. Badger is opened with its default
// SyncWrites=false, so a committed transaction lives in the active memtable's
// WAL and the value log without an fsync; with a 128MiB default memtable and
// only a few MiB of blocks per hour at chain tip, an unclean shutdown can
// discard hours of committed blocks. badger.DB.Sync syncs both the memtable WAL
// and the value log, which is what makes those commits recoverable on reopen.
// It is a no-op for in-memory and read-only stores.
func (d *BlobStoreBadger) Sync() error {
	db := d.DB()
	if db == nil {
		return nil
	}
	if err := db.Sync(); err != nil {
		return fmt.Errorf("badger sync: %w", err)
	}
	return nil
}

// NewTransaction creates a new badger transaction. A store that is closed or
// not yet open yields a transaction reporting types.ErrBlobStoreUnavailable
// from every operation, rather than one built from a closed *badger.DB.
//
// Building one from a closed DB can hang forever. badger.DB.NewTransaction
// takes a read timestamp through oracle.readTs, which waits on the commit
// watermark with context.Background(). Close stops that watermark's process
// goroutine, and a Done mark still queued when the close signal arrives can
// be dropped, because y/watermark.go selects between the mark channel and the
// close signal and Go picks randomly when both are ready. doneUntil then
// stays behind nextTxnTs-1 permanently and the wait has no context to cancel
// it.
//
// IsClosed narrows this window rather than eliminating it. A store closed
// concurrently with this call already breaks the database.New contract, which
// requires the stores to outlive Database.Close.
func (d *BlobStoreBadger) NewTransaction(update bool) types.Txn {
	db := d.DB()
	if db == nil || db.IsClosed() {
		return newBadgerTxn(d, nil)
	}
	return newBadgerTxn(d, db.NewTransaction(update))
}

// Get retrieves a value from badger within a transaction
func (d *BlobStoreBadger) Get(
	txn types.Txn,
	key []byte,
) ([]byte, error) {
	return d.GetContextLimited(context.Background(), txn, key, math.MaxInt64)
}

// GetContextLimited retrieves at most maxBytes from badger within a
// transaction. Badger does not provide a cancellable value-copy operation, so
// ctx is checked before and after the copy.
//
//nolint:contextcheck // optional store interface receives caller context
func (d *BlobStoreBadger) GetContextLimited(
	ctx context.Context,
	txn types.Txn,
	key []byte,
	maxBytes int64,
) ([]byte, error) {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return nil, err
	}
	if maxBytes < 0 {
		return nil, fmt.Errorf("invalid maximum blob size %d", maxBytes)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	item, err := badgerTxn.tx.Get(key)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, types.ErrBlobKeyNotFound
		}
		return nil, err
	}
	if item.ValueSize() > maxBytes {
		return nil, fmt.Errorf(
			"%w of %d bytes", types.ErrBlobTooLarge, maxBytes,
		)
	}
	value, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	if int64(len(value)) > maxBytes {
		return nil, fmt.Errorf(
			"%w of %d bytes", types.ErrBlobTooLarge, maxBytes,
		)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return value, nil
}

// Set stores a key-value pair in badger within a transaction
func (d *BlobStoreBadger) Set(txn types.Txn, key, val []byte) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return err
	}
	return badgerTxn.set(key, val)
}

// Delete removes a key from badger within a transaction
func (d *BlobStoreBadger) Delete(txn types.Txn, key []byte) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return err
	}
	return badgerTxn.delete(key)
}

// NewIterator creates an iterator for badger within a transaction.
//
// Important: items returned by the iterator's `Item()` must only be
// accessed while the transaction used to create the iterator is still
// active. Implementations may validate transaction state at access time
// (for example `ValueCopy` may fail if the transaction has been committed
// or rolled back). Typical usage iterates and accesses item values within
// the same transaction scope.
func (d *BlobStoreBadger) NewIterator(
	txn types.Txn,
	opts types.BlobIteratorOptions,
) (iter types.BlobIterator) {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return &errorIterator{err: err}
	}
	iterOpts := badger.IteratorOptions{
		Prefix:  opts.Prefix,
		Reverse: opts.Reverse,
	}
	defer func() {
		if r := recover(); r != nil {
			var err error
			switch v := r.(type) {
			case error:
				err = v
			case string:
				err = errors.New(v)
				if v == badger.ErrDBClosed.Error() {
					err = fmt.Errorf("%w: %s", badger.ErrDBClosed, v)
				}
			default:
				panic(r)
			}
			d.logger.Warn(
				"iterator creation failed during shutdown",
				"panic", r,
				"error", err,
			)
			if errors.Is(err, badger.ErrDBClosed) {
				iter = &errorIterator{
					err: fmt.Errorf(
						"%w: %w",
						types.ErrBlobStoreUnavailable,
						err,
					),
				}
				return
			}
			panic(r)
		}
	}()
	return &badgerIterator{iter: badgerTxn.tx.NewIterator(iterOpts)}
}

// SetBlock stores a block with its metadata and index
func (d *BlobStoreBadger) SetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
	cborData []byte,
	id uint64,
	blockType uint,
	height uint64,
	prevHash []byte,
) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return err
	}
	tmpMetadata := types.BlockMetadata{
		ID:       id,
		Type:     blockType,
		Height:   height,
		PrevHash: prevHash,
	}
	keyLen := len(types.BlockBlobKeyPrefix) + 8 + len(hash)
	indexKeyLen := len(types.BlockBlobIndexKeyPrefix) + 8
	metadataKeyLen := keyLen + len(types.BlockBlobMetadataKeySuffix)
	hashIndexKeyLen := len(types.BlockHashIndexKeyPrefix) + len(hash)
	packedLen := keyLen + indexKeyLen + metadataKeyLen + hashIndexKeyLen
	if d.compactBlockMetadata {
		packedLen += types.BlockMetadataBinarySize(prevHash)
	}
	packed := make([]byte, packedLen)
	key := packed[:keyLen]
	buildBlockBlobKey(key, slot, hash)
	if err := badgerTxn.set(key, cborData); err != nil {
		return err
	}
	// Block index to point key
	indexKeyStart := keyLen
	indexKeyEnd := indexKeyStart + indexKeyLen
	indexKey := packed[indexKeyStart:indexKeyEnd]
	buildBlockBlobIndexKey(indexKey, id)
	if err := badgerTxn.set(indexKey, key); err != nil {
		return err
	}
	// Hash-to-block-key index for O(1) BlockByHash lookups
	hashIndexStart := indexKeyEnd
	hashIndexEnd := hashIndexStart + hashIndexKeyLen
	hashIndexKey := packed[hashIndexStart:hashIndexEnd]
	copy(hashIndexKey, types.BlockHashIndexKeyPrefix)
	copy(hashIndexKey[len(types.BlockHashIndexKeyPrefix):], hash)
	if err := badgerTxn.set(hashIndexKey, key); err != nil {
		return err
	}
	// Block metadata by point
	metadataKeyStart := hashIndexEnd
	metadataKeyEnd := metadataKeyStart + metadataKeyLen
	metadataKey := packed[metadataKeyStart:metadataKeyEnd]
	buildBlockBlobMetadataKey(metadataKey, key)
	var tmpMetadataBytes []byte
	if d.compactBlockMetadata {
		tmpMetadataBytes = packed[metadataKeyEnd:]
		if err := marshalBlockMetadataInto(tmpMetadataBytes, tmpMetadata); err != nil {
			return err
		}
	} else {
		tmpMetadataBytes, err = cbor.Encode(tmpMetadata)
		if err != nil {
			return err
		}
	}
	if err := badgerTxn.set(metadataKey, tmpMetadataBytes); err != nil {
		return err
	}
	return nil
}

// GetBlock retrieves a block's CBOR data and metadata
func (d *BlobStoreBadger) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return nil, types.BlockMetadata{}, err
	}
	key := types.BlockBlobKey(slot, hash)
	val, err := badgerTxn.tx.Get(key)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, types.BlockMetadata{}, types.ErrBlobKeyNotFound
		}
		return nil, types.BlockMetadata{}, err
	}
	cborData, err := val.ValueCopy(nil)
	if err != nil {
		return nil, types.BlockMetadata{}, err
	}
	// Read the metadata key whether or not the bp value is an expiry marker.
	// Expired blocks keep their metadata so a wrapping archive proxy
	// can populate models.Block.ID from the local node's bi index when
	// fetching the CBOR remotely.
	metadataKey := types.BlockBlobMetadataKey(key)
	metadataVal, err := badgerTxn.tx.Get(metadataKey)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			if types.IsBlockTombstone(cborData) {
				return nil, types.BlockMetadata{},
					&types.HistoryExpiredError{Slot: slot, Hash: hash}
			}
			return nil, types.BlockMetadata{}, types.ErrBlobKeyNotFound
		}
		return nil, types.BlockMetadata{}, err
	}
	metadataBytes, err := metadataVal.ValueCopy(nil)
	if err != nil {
		return nil, types.BlockMetadata{}, err
	}
	tmpMetadata, err := unmarshalBlockMetadata(metadataBytes)
	if err != nil {
		return nil, types.BlockMetadata{}, err
	}
	if types.IsBlockTombstone(cborData) {
		return nil, tmpMetadata,
			&types.HistoryExpiredError{Slot: slot, Hash: hash}
	}
	return cborData, tmpMetadata, nil
}

// DeleteBlock removes a block and its associated data
func (d *BlobStoreBadger) DeleteBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
	id uint64,
) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return err
	}
	key := types.BlockBlobKey(slot, hash)
	if err := badgerTxn.delete(key); err != nil {
		return err
	}
	indexKey := types.BlockBlobIndexKey(id)
	if err := badgerTxn.delete(indexKey); err != nil {
		return err
	}
	metadataKey := types.BlockBlobMetadataKey(key)
	if err := badgerTxn.delete(metadataKey); err != nil {
		return err
	}
	// Clean up hash-to-block-key index
	hashIndexKey := types.BlockHashIndexKey(hash)
	if err := badgerTxn.delete(hashIndexKey); err != nil {
		return err
	}
	return nil
}

// TombstoneBlock overwrites a block's CBOR with an expired-history marker.
// GetBlock reads the bp value, sees the marker, and returns
// types.ErrHistoryExpired so an archive proxy can intercept it.
//
// What stays:
//
//   - bi<id>: required by BlockByIndex (the chain iterator translates
//     id→key here; no equivalent index exists in metadata).
//
//   - bh<hash>: BlockByHash resolves only through this index and treats
//     a missing entry as a hard miss (ErrBlockNotFound), so the entry
//     must survive tombstoning to keep the block reachable by hash.
//
//   - bp_metadata: kept so bark can populate models.Block.ID (and the
//     other small metadata fields) when surfacing a CBOR fetched from
//     the archive. Without this the chain iterator's BlockByIndex path
//     gets ID=0 and immediately returns ErrIteratorChainTip.
func (d *BlobStoreBadger) TombstoneBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return err
	}
	key := types.BlockBlobKey(slot, hash)
	return badgerTxn.set(key, types.BlockTombstone())
}

// SetUtxo stores a UTxO's CBOR data
func (d *BlobStoreBadger) SetUtxo(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
	cborData []byte,
) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return err
	}
	key := types.UtxoBlobKey(txId, outputIdx)
	return badgerTxn.set(key, cborData)
}

// GetUtxo retrieves a UTxO's CBOR data
func (d *BlobStoreBadger) GetUtxo(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
) ([]byte, error) {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return nil, err
	}
	key := types.UtxoBlobKey(txId, outputIdx)
	val, err := badgerTxn.tx.Get(key)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, types.ErrBlobKeyNotFound
		}
		return nil, err
	}
	return val.ValueCopy(nil)
}

// DeleteUtxo removes a UTxO's data
func (d *BlobStoreBadger) DeleteUtxo(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return err
	}
	key := types.UtxoBlobKey(txId, outputIdx)
	return badgerTxn.delete(key)
}

// SetTx stores a transaction's offset data
func (d *BlobStoreBadger) SetTx(
	txn types.Txn,
	txHash []byte,
	offsetData []byte,
) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return fmt.Errorf("SetTx: validate txn: %w", err)
	}
	key := types.TxBlobKey(txHash)
	if err := badgerTxn.set(key, offsetData); err != nil {
		return fmt.Errorf("SetTx: set key %x: %w", key, err)
	}
	return nil
}

// GetTx retrieves a transaction's offset data
func (d *BlobStoreBadger) GetTx(
	txn types.Txn,
	txHash []byte,
) ([]byte, error) {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("GetTx: validate txn: %w", err)
	}
	key := types.TxBlobKey(txHash)
	val, err := badgerTxn.tx.Get(key)
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, types.ErrBlobKeyNotFound
		}
		return nil, fmt.Errorf("GetTx: get key %x: %w", key, err)
	}
	data, err := val.ValueCopy(nil)
	if err != nil {
		return nil, fmt.Errorf("GetTx: copy value for key %x: %w", key, err)
	}
	return data, nil
}

// DeleteTx removes a transaction's offset data
func (d *BlobStoreBadger) DeleteTx(
	txn types.Txn,
	txHash []byte,
) error {
	badgerTxn, err := d.validateTxn(txn)
	if err != nil {
		return fmt.Errorf("DeleteTx: validate txn: %w", err)
	}
	key := types.TxBlobKey(txHash)
	if err := badgerTxn.delete(key); err != nil {
		return fmt.Errorf("DeleteTx: delete key %x: %w", key, err)
	}
	return nil
}

func (d *BlobStoreBadger) GetBlockURL(
	ctx context.Context,
	txn types.Txn,
	point ocommon.Point,
) (types.SignedURL, types.BlockMetadata, error) {
	return types.SignedURL{}, types.BlockMetadata{},
		errors.New("badger: GetBlockURL not supported")
}
