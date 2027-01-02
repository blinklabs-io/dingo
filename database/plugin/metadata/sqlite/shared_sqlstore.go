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

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	// Registers the aggregate sqlstore's account totals call on SQLite.
	_ "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite/bigintsum"
	_ "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlite/coinsum"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	driversqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var sharedMemoryDBSequence atomic.Uint64

const maxVacuumIntervalSeconds uint64 = uint64(
	(1<<63 - 1) / int64(time.Second),
)

// openMaintenanceDB opens a single-connection pool that is neither writeDB nor
// readDB, for work that must not occupy writeDB's sole connection. SQLite
// tracks locks per database file rather than per database/sql connection, so
// it still contends with the pools at the SQLite level.
func openMaintenanceDB(
	databaseURI string,
	busyTimeout time.Duration,
) (*sql.DB, error) {
	db, err := sqlstore.OpenDB(
		"sqlite",
		fmt.Sprintf(
			"%s?_pragma=busy_timeout(%d)",
			databaseURI,
			busyTimeout.Milliseconds(),
		),
		"sqlite",
		false, // short-lived per-run connection; not worth tracing
	)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// vacuumChunkPages bounds how many free pages one incremental vacuum step
// releases, and therefore how long that step holds SQLite's write lock.
const vacuumChunkPages = 1000

// sqliteVacuum returns the optional periodic space-reclaim callback.
//
// A full VACUUM rewrites the whole file under SQLite's database-wide write
// lock, and no connection choice avoids that lock. Issued on any connection
// outside writeDB, a ledger write waits in SQLite's busy handler and fails
// with SQLITE_BUSY once its busy_timeout elapses, which ledger code does not
// retry. The callback therefore runs on writeDB, where writers queue in Go
// until it finishes or yields, and keeps each hold short: see vacuumWith.
func sqliteVacuum(
	writeDB *sql.DB,
	intervalSeconds uint64,
) (func(context.Context) error, time.Duration, error) {
	if intervalSeconds == 0 {
		return nil, 0, nil
	}
	if intervalSeconds > maxVacuumIntervalSeconds {
		return nil, 0, fmt.Errorf(
			"SQLite vacuumIntervalSeconds exceeds maximum %d",
			maxVacuumIntervalSeconds,
		)
	}
	return func(ctx context.Context) error {
		return vacuumWith(ctx, writeDB, vacuumChunkPages)
	}, time.Duration(intervalSeconds) * time.Second, nil // #nosec G115 -- bounded above by maxVacuumIntervalSeconds
}

// vacuumWith reclaims free pages in bounded steps. A database whose
// auto_vacuum mode is not INCREMENTAL is converted first, which needs one
// full VACUUM; after that each step releases at most chunkPages pages and
// returns the write connection to the pool, so queued ledger writes run
// between steps instead of waiting for the whole file to be rewritten.
func vacuumWith(
	ctx context.Context,
	writeDB *sql.DB,
	chunkPages int,
) error {
	const autoVacuumIncremental = 2
	var mode int
	if err := writeDB.QueryRowContext(
		ctx,
		"PRAGMA auto_vacuum",
	).Scan(&mode); err != nil {
		return fmt.Errorf("read auto_vacuum mode: %w", err)
	}
	if mode != autoVacuumIncremental {
		conn, err := writeDB.Conn(ctx)
		if err != nil {
			return fmt.Errorf("acquire write connection: %w", err)
		}
		// The new mode only takes effect through the VACUUM that follows
		// it, on the same connection.
		_, err = conn.ExecContext(ctx, "PRAGMA auto_vacuum = INCREMENTAL")
		if err == nil {
			_, err = conn.ExecContext(ctx, "VACUUM")
		}
		closeErr := conn.Close()
		if err != nil {
			return errors.Join(
				fmt.Errorf("convert to incremental auto_vacuum: %w", err),
				closeErr,
			)
		}
		if closeErr != nil {
			return closeErr
		}
	}
	previousFree := -1
	for {
		var free int
		if err := writeDB.QueryRowContext(
			ctx,
			"PRAGMA freelist_count",
		).Scan(&free); err != nil {
			return fmt.Errorf("read freelist_count: %w", err)
		}
		if free == 0 {
			return nil
		}
		if previousFree >= 0 && free >= previousFree {
			return fmt.Errorf(
				"incremental vacuum made no progress: freelist_count was %d and is now %d",
				previousFree,
				free,
			)
		}
		previousFree = free
		if _, err := writeDB.ExecContext(
			ctx,
			fmt.Sprintf("PRAGMA incremental_vacuum(%d)", chunkPages),
		); err != nil {
			return fmt.Errorf("incremental vacuum: %w", err)
		}
	}
}

// sqliteCommonPragmas is the DSN fragment applied to both the write and read
// pools. busy_timeout leads defensively -- modernc.org/sqlite always hoists
// it ahead of the rest of the _pragma list regardless of DSN order, but
// listing it first here keeps the DSN self-documenting and matches the
// order the driver actually applies it in. Anything the driver ran before
// busy_timeout took effect would have no busy handler installed and would
// fail immediately on contention.
//
// journal_mode is deliberately absent: see ensureWALJournalMode. Everything
// else here is per-connection state that has to be set on each one.
//
// wal_autocheckpoint is deliberately absent: modernc.org/sqlite applies
// the _pragma values of a DSN in sorted order, so a pragma that appears
// twice takes the value that sorts last, not the one listed last. Each
// DSN therefore carries it exactly once: sqliteWritePragmas sets it to 0 and
// sqliteReadPragmas keeps the 10000-page threshold.
//
// journal_size_limit(67108864) lets SQLite shrink a reset WAL to at most
// 64 MiB. It does not bound an active WAL or one that cannot reset because a
// reader still holds an older snapshot; checkpointWAL's periodic TRUNCATE
// remains the path that can bring an idle WAL all the way to zero.
//
// Durability: per DATABASE.md's Cross-Store Durability Contract, synchronous
// NORMAL under WAL mode fsyncs the WAL when a checkpoint backfills it, not
// after every commit. A committed transaction survives an application crash
// (its frames are already in the OS page cache), but an OS crash or power loss
// can roll back the commits made since the last checkpoint that synced the
// WAL. The write connection never checkpoints at commit (sqliteWritePragmas),
// so that window is bounded by time rather than by WAL size: checkpointWAL's
// PASSIVE checkpoint every checkpointInterval, or longer while a reader's
// snapshot leaves PASSIVE no frame it may backfill. A rolled-back window is not
// corruption: SQLite's WAL replay restores an earlier consistent point, and
// Dingo resumes chain-sync from whatever tip the metadata store reports after
// any restart (ledger.LedgerState.loadTip), re-fetching and re-applying any
// blocks peers show as missing via the ordinary FindIntersect/chain-sync path
// -- the same mechanism that recovers from an explicit rollback or from the
// Badger-behind-metadata race the Cross-Store Durability Contract documents.
//
// threads(4) lets SQLite use sorter helpers for large sorts in steady-state
// queries. Schema upgrades and deferred index builds disable helpers on
// their pinned connection for the duration of the bulk operation.
//
// cache_size and mmap_size are absent for the same reason as
// wal_autocheckpoint: each pool's DSN carries its own sizes once, from
// sqliteMemoryPragmas.
const sqliteCommonPragmas = "&_pragma=busy_timeout(30000)" +
	"&_pragma=synchronous(NORMAL)" +
	"&_pragma=journal_size_limit(67108864)" +
	"&_pragma=foreign_keys(1)" +
	"&_pragma=threads(4)"

// Default SQLite memory sizes in MiB. cache_size is private to each
// connection, while every connection's memory map shares the OS page cache.
// The single write connection therefore gets the large page cache, and the
// read pool relies on the shared map with a modest cache per connection, so
// the total does not grow with maxConnections. A full API store (the IndexerDB
// when one is configured) takes the replay's writes during catch-up and the
// API's reads, so it gets a larger write cache and map than a core store. Its
// epoch-boundary write transactions spill into the WAL when the write cache is
// too small, so that cache is sized from host memory: see apiWriteCacheSizeMb.
// Pages are allocated as they are used, so a small database stays small.
const (
	defaultCoreWriteCacheSizeMb uint64 = 128
	// The API write cache default is host memory divided by
	// apiWriteCacheHostDivisor, within these bounds. The minimum also
	// applies when host memory is unknown.
	apiWriteCacheHostDivisor uint64 = 16
	minAPIWriteCacheSizeMb   uint64 = 256
	maxAPIWriteCacheSizeMb   uint64 = 2048
	defaultReadCacheSizeMb   uint64 = 32
	defaultCoreMmapSizeMb    uint64 = 256
	defaultAPIMmapSizeMb     uint64 = 1024
	// maxSQLiteMemorySizeMb bounds each size so its conversion to KiB or
	// bytes cannot overflow the int64 SQLite takes.
	maxSQLiteMemorySizeMb uint64 = 1 << 20
)

// sqliteMemorySizes are a file-backed store's page cache and memory map sizes
// in MiB.
type sqliteMemorySizes struct {
	writeCacheMb uint64
	readCacheMb  uint64
	mmapMb       uint64
}

// resolveSQLiteMemorySizes applies config over the defaults for storageMode.
// A zero field selects the default. profile names a partial IndexerDB store
// and is empty otherwise. hostMemoryBytes is the memory available to the
// process, or zero when it is unknown.
func resolveSQLiteMemorySizes(
	config Config,
	storageMode string,
	profile string,
	hostMemoryBytes uint64,
) (sqliteMemorySizes, error) {
	sizes := sqliteMemorySizes{
		writeCacheMb: defaultCoreWriteCacheSizeMb,
		readCacheMb:  defaultReadCacheSizeMb,
		mmapMb:       defaultCoreMmapSizeMb,
	}
	// Only a core node opens a partial profile store, in API mode, so it
	// keeps the core sizes.
	if storageMode == types.StorageModeAPI && profile == "" {
		sizes.writeCacheMb = apiWriteCacheSizeMb(hostMemoryBytes)
		sizes.mmapMb = defaultAPIMmapSizeMb
	}
	for _, field := range []struct {
		name       string
		configured uint64
		resolved   *uint64
	}{
		{"writeCacheSizeMb", config.WriteCacheSizeMb, &sizes.writeCacheMb},
		{"readCacheSizeMb", config.ReadCacheSizeMb, &sizes.readCacheMb},
		{"mmapSizeMb", config.MmapSizeMb, &sizes.mmapMb},
	} {
		if field.configured > maxSQLiteMemorySizeMb {
			return sqliteMemorySizes{}, fmt.Errorf(
				"SQLite %s exceeds maximum %d",
				field.name,
				maxSQLiteMemorySizeMb,
			)
		}
		if field.configured > 0 {
			*field.resolved = field.configured
		}
	}
	return sizes, nil
}

// apiWriteCacheSizeMb is an API store's default write cache in MiB on a host
// with hostMemoryBytes of memory, or with an unknown amount when zero.
func apiWriteCacheSizeMb(hostMemoryBytes uint64) uint64 {
	return min(
		max(
			(hostMemoryBytes/apiWriteCacheHostDivisor)>>20,
			minAPIWriteCacheSizeMb,
		),
		maxAPIWriteCacheSizeMb,
	)
}

// sqliteMemoryPragmas is the DSN fragment setting one pool's page cache and
// memory map. A negative cache_size is a size in KiB rather than in pages.
func sqliteMemoryPragmas(cacheMb, mmapMb uint64) string {
	return fmt.Sprintf(
		"&_pragma=cache_size(-%d)&_pragma=mmap_size(%d)",
		cacheMb*1024,
		mmapMb<<20,
	)
}

// reportSQLiteMemory logs the cache and memory map sizes requested for each
// pool beside the sizes SQLite applied, read back from a connection of that
// pool. SQLite clamps mmap_size to the maximum compiled into the library,
// which is below the largest accepted mmapSizeMb, so the requested and
// applied values can differ.
func reportSQLiteMemory(
	ctx context.Context,
	logger *slog.Logger,
	writeDB *sql.DB,
	readDB *sql.DB,
	sizes sqliteMemorySizes,
) error {
	writeMmap, writeCacheKiB, err := readSQLiteMemory(ctx, writeDB)
	if err != nil {
		return fmt.Errorf("write connection: %w", err)
	}
	readMmap, readCacheKiB, err := readSQLiteMemory(ctx, readDB)
	if err != nil {
		return fmt.Errorf("read connection: %w", err)
	}
	// Every size is at most maxSQLiteMemorySizeMb, so these fit an int64.
	requestedMmap := int64(sizes.mmapMb << 20)              //nolint:gosec
	requestedWriteCache := int64(sizes.writeCacheMb * 1024) //nolint:gosec
	requestedReadCache := int64(sizes.readCacheMb * 1024)   //nolint:gosec
	clamped := writeMmap < requestedMmap || readMmap < requestedMmap
	level := slog.LevelInfo
	if clamped {
		level = slog.LevelWarn
	}
	logger.Log(
		ctx,
		level,
		"SQLite memory map and page cache",
		"requested_mmap_bytes", requestedMmap,
		"write_mmap_bytes", writeMmap,
		"read_mmap_bytes", readMmap,
		"clamped", clamped,
		"requested_write_cache_kib", requestedWriteCache,
		"write_cache_kib", writeCacheKiB,
		"requested_read_cache_kib", requestedReadCache,
		"read_cache_kib", readCacheKiB,
	)
	return nil
}

// readSQLiteMemory returns a connection's applied mmap_size in bytes and
// cache_size in KiB. cache_size is negative when it is a size rather than a
// page count.
func readSQLiteMemory(
	ctx context.Context,
	db *sql.DB,
) (mmapBytes int64, cacheKiB int64, err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = conn.Close() }()
	if err := conn.QueryRowContext(ctx, "PRAGMA mmap_size").Scan(&mmapBytes); err != nil {
		return 0, 0, err
	}
	if err := conn.QueryRowContext(ctx, "PRAGMA cache_size").Scan(&cacheKiB); err != nil {
		return 0, 0, err
	}
	if cacheKiB < 0 {
		cacheKiB = -cacheKiB
	}
	return mmapBytes, cacheKiB, nil
}

// sqliteWritePragmas is appended to the write pool's DSN only.
//
// wal_autocheckpoint(0) keeps SQLite from running an automatic checkpoint
// inside COMMIT on the write connection, where the copy of WAL frames into the
// database file and its fsync would stall the single writer. checkpointWAL
// drains the WAL from its own connection instead.
//
// temp_store(MEMORY) keeps SQLite's statement journals off disk. A multi-row
// INSERT ... RETURNING inside a write transaction saves every page it
// modifies to a statement journal so a constraint failure can undo just that
// statement; the journal spills to an anonymous temp file once it outgrows
// SQLite's 64 KiB in-memory threshold, which a 32-row UTxO batch spread
// across the indexes routinely does, and with temp_store=MEMORY the journal is
// never given a file. The journal is bounded by the pages one statement
// touches. Schema upgrades and deferred index builds temporarily use disk
// for their journals and sorter runs, then restore the writer's settings.
const sqliteWritePragmas = "&_pragma=temp_store(MEMORY)" +
	"&_pragma=wal_autocheckpoint(0)"

// sqliteReadPragmas is appended to the read pool's DSN only. Read-only
// connections never commit a write, so the threshold has no effect on them;
// it is kept at the former shared value.
const sqliteReadPragmas = "&_pragma=wal_autocheckpoint(10000)"

// checkpointInterval is how often checkpointWAL runs a PASSIVE checkpoint.
// The write connection's automatic checkpoint is disabled (see
// sqliteWritePragmas), so this ticker is what bounds WAL growth. Every
// checkpointTruncateEvery-th tick also attempts TRUNCATE once PASSIVE drains
// the WAL, which keeps the TRUNCATE cadence at two minutes.
//
// PASSIVE -- the mode SQLite's auto-checkpoint mechanism runs -- like
// FULL and RESTART, backfills WAL frames into metadata.sqlite and lets
// future writes reuse the reclaimed space, but does not shrink the -wal file
// itself. journal_size_limit can shrink the file when SQLite resets the WAL;
// SQLITE_CHECKPOINT_TRUNCATE can bring it to zero. Verified
// directly against a copy of a live, actively-growing metadata.sqlite: with
// zero readers blocking it (every attempt reported busy=0 with
// checkpointed==log, i.e. a fully successful checkpoint), PASSIVE, FULL, and
// RESTART each left a 68062432-byte -wal file at exactly 68062432 bytes,
// while TRUNCATE alone dropped it to 0. So dingo_database_sql_wal_bytes (a
// plain os.Stat of that file -- see metrics.go) can never show a single
// decrease under PASSIVE checkpoints alone, no matter how well passive
// checkpointing is working underneath -- the file's on-disk footprint is a
// high-water mark under PASSIVE checkpoints alone. The configured
// journal_size_limit caps a reset WAL at 64 MiB; checkpointWAL is the path
// that can bring it to zero, using a periodic, independent TRUNCATE
// checkpoint attempt. This is best-effort, not an unconditional ceiling: a
// reader holding an old snapshot can prevent WAL reset and make a given
// TRUNCATE attempt busy (see checkpointBusyTimeout below), in which case the
// file stays at its current size until a later reset or tick succeeds.
const checkpointInterval = 2 * time.Second

// checkpointTruncateEvery is the number of checkpointInterval ticks between
// TRUNCATE attempts.
const checkpointTruncateEvery = 60

// checkpointBusyTimeout bounds how long a single checkpoint attempt waits for
// any SQLite lock before giving up and retrying on the next tick.
//
// The attempt is deliberately never issued against writeDB. PRAGMA
// wal_checkpoint(TRUNCATE) invokes the driver's busy handler synchronously
// inside the call, and neither Go context cancellation nor a select loop
// around it can interrupt that wait once the call has entered the driver:
// verified directly, cancelling the context at 300ms still let a blocking
// wal_checkpoint(TRUNCATE) run for the full busy_timeout(30000) before
// returning. Issuing the checkpoint from writeDB -- which is capped at
// SetMaxOpenConns(1) -- would therefore hold the only connection every real
// write needs for up to 30 seconds whenever a readDB snapshot is open:
// measured, a checkpoint attempt against writeDB with one open readDB
// snapshot took 30.04s, blocked a concurrent writeDB insert for 29.99s of
// that, and still finished with busy=1 (no truncation). A dedicated
// connection with busy_timeout(0) returns the busy=1 outcome immediately.
// checkpointWAL below runs its statements on that dedicated connection
// instead, so a checkpoint blocked by a SQLite lock returns at once rather
// than waiting out a busy timeout.
const checkpointBusyTimeout = 0 * time.Millisecond

// checkpointWAL returns a Store.Checkpoint callback that attempts
// PRAGMA wal_checkpoint on checkpointInterval's ticker (see openSQLStore) --
// PASSIVE first and TRUNCATE only once PASSIVE reports the WAL fully drained,
// see checkpointWALWith -- against a dedicated connection opened fresh for each
// attempt and closed immediately after -- never against writeDB or readDB.
// See checkpointBusyTimeout's doc comment for why: a checkpoint blocked by a
// SQLite lock has to give up at once rather than occupy writeDB's sole
// connection for a busy timeout. SQLite
// tracks WAL locks at the shared-memory/file level rather than per
// database/sql connection, so a separate connection to the same file still
// correctly observes (or reports busy against) a snapshot readDB holds open.
//
// TRUNCATE, not the safer-sounding RESTART, is deliberate: checkpointInterval's
// doc comment above shows RESTART does not shrink the file at all, so it
// cannot make dingo_database_sql_wal_bytes move. If a reader or writer holds
// a lock, PRAGMA wal_checkpoint reports busy=1 with a partial checkpointed
// count rather than an error -- logged at Warn so a persistently blocked
// checkpoint (rather than a single slow tick) is visible to an operator, and
// left for the next tick to retry rather than retried in a loop here.
//
// The TRUNCATE attempt holds writeDB's only connection (see
// holdWriteConnection) while it runs, so no write transaction of the write
// pool is open when it asks SQLite for the writer lock. It issues no statement
// on that connection, but writes wait for the attempt to finish: briefly when
// it is deferred, and for the frame copy and database fsync when it runs
// TRUNCATE.
// The copy is bounded by lateTruncateGate until maxTruncateDeferrals
// consecutive deferrals lift its limit; the fsync is not bounded.
func checkpointWAL(
	databaseURI string,
	writeDB *sql.DB,
	logger *slog.Logger,
) func(context.Context) error {
	return checkpointWALEvery(
		checkpointTruncateEvery,
		checkpointWALRunnerHoldingWriter(databaseURI, writeDB, logger),
	)
}

// passiveCheckpointWAL returns the Store.BulkCheckpoint callback: a PASSIVE
// checkpoint on its own connection, which never takes the writer lock, so the
// WAL is still backfilled while startup migrations commit, before the
// checkpointWAL ticker starts.
func passiveCheckpointWAL(
	databaseURI string,
	logger *slog.Logger,
) func(context.Context) error {
	run := checkpointWALRunner(databaseURI, logger)
	return func(ctx context.Context) error {
		return run(ctx, false)
	}
}

// checkpointWALRunner returns a checkpointTick run against a dedicated
// connection opened for the call, with no claim on the write connection.
func checkpointWALRunner(
	databaseURI string,
	logger *slog.Logger,
) func(context.Context, bool) error {
	return checkpointWALRunnerHoldingWriter(databaseURI, nil, logger)
}

// checkpointWALRunnerHoldingWriter is checkpointWALRunner whose TRUNCATE
// attempt holds writeDB's connection when writeDB is not nil.
//
// TRUNCATE needs an instant with no write transaction open, and the catch-up
// writer runs one write transaction after another while a planner-statistics
// ANALYZE holds the connection for minutes, so an attempt that merely tries
// finds the writer lock held at every tick and the WAL is never reset. Holding
// the connection queues the attempt ahead of the writer's next transaction.
// Frames committed between the PASSIVE checkpoint and the reservation are
// revalidated once the connection is held; see truncateHoldingWriter.
func checkpointWALRunnerHoldingWriter(
	databaseURI string,
	writeDB *sql.DB,
	logger *slog.Logger,
) func(context.Context, bool) error {
	var gate lateTruncateGate
	return func(ctx context.Context, truncate bool) error {
		db, err := openMaintenanceDB(databaseURI, checkpointBusyTimeout)
		if err != nil {
			return fmt.Errorf("open WAL checkpoint connection: %w", err)
		}
		defer func() {
			_ = db.Close()
		}()

		return checkpointTick(
			ctx,
			logger,
			truncate,
			func(ctx context.Context, mode string) (int, int, int, error) {
				if mode == "TRUNCATE" && writeDB != nil {
					return truncateHoldingWriter(ctx, db, writeDB, &gate)
				}
				return walCheckpoint(ctx, db, mode)
			},
		)
	}
}

// walCheckpoint runs PRAGMA wal_checkpoint(mode) on db and returns SQLite's
// (busy, log, checkpointed) result row.
func walCheckpoint(
	ctx context.Context,
	db *sql.DB,
	mode string,
) (int, int, int, error) {
	var busy, walLog, checkpointed int
	row := db.QueryRowContext(
		ctx,
		fmt.Sprintf("PRAGMA wal_checkpoint(%s)", mode),
	)
	if err := row.Scan(&busy, &walLog, &checkpointed); err != nil {
		return 0, 0, 0, err
	}
	return busy, walLog, checkpointed, nil
}

// maxLateWALFrames is the most uncheckpointed WAL frames the first TRUNCATE
// attempt accepts after it has reserved the write connection. The PASSIVE
// checkpoint that gated the attempt ran before the reservation, so a writer
// can have committed frames in between; TRUNCATE would copy and fsync them
// while the reservation excludes every application writer. Past the limit the
// attempt is deferred to the next truncate tick. A small tail is still
// accepted, because rejecting every late frame would starve the reset under a
// writer that commits continuously.
//
// This bounds the frame copying a reserved attempt may do, not the latency of
// the database fsync that follows it.
const maxLateWALFrames = 64

const (
	// lateWALGrowth multiplies the accepted tail after each consecutive
	// deferral.
	lateWALGrowth = 4
	// maxLateWALFramesCeiling is the largest tail an attempt accepts before
	// maxTruncateDeferrals consecutive deferrals.
	maxLateWALFramesCeiling = 4096
	// maxTruncateDeferrals is how many consecutive attempts may defer. The
	// next attempt truncates whatever the tail is: a writer whose every
	// transaction leaves more than maxLateWALFramesCeiling frames, as an
	// IndexerDB catch-up batch does, would otherwise never let the WAL reset,
	// and it would grow for as long as that writer runs.
	maxTruncateDeferrals = 4
)

// lateTruncateGate chooses the tail limit of each reserved TRUNCATE attempt.
// Under a writer that commits continuously the tail left by the wait for the
// write connection can stay above maxLateWALFrames at every attempt, and a
// fixed limit would then never reset the WAL. Each consecutive deferral
// therefore raises the next attempt's limit by lateWALGrowth, up to
// maxLateWALFramesCeiling. After maxTruncateDeferrals consecutive deferrals
// the limit is lifted, so a tail that is always above the ceiling still
// resets the WAL. An attempt that resets the WAL starts the sequence over; a
// busy one leaves it unchanged.
type lateTruncateGate struct {
	deferrals atomic.Int64
}

func (g *lateTruncateGate) limit() int {
	deferrals := g.deferrals.Load()
	if deferrals >= maxTruncateDeferrals {
		return math.MaxInt
	}
	limit := maxLateWALFrames
	for range deferrals {
		limit *= lateWALGrowth
		if limit >= maxLateWALFramesCeiling {
			return maxLateWALFramesCeiling
		}
	}
	return limit
}

func (g *lateTruncateGate) record(deferred bool) {
	if deferred {
		g.deferrals.Add(1)
		return
	}
	g.deferrals.Store(0)
}

// truncateHoldingWriter reserves writeDB's connection, revalidates how many
// frames are still uncheckpointed with a non-copying NOOP checkpoint, and
// runs TRUNCATE only when that tail is within the gate's current limit. A
// deferral is reported as busy so the caller logs it and retries on the next
// tick. Only a TRUNCATE that is not busy resets the gate.
func truncateHoldingWriter(
	ctx context.Context,
	db *sql.DB,
	writeDB *sql.DB,
	gate *lateTruncateGate,
) (int, int, int, error) {
	release, err := holdWriteConnection(ctx, writeDB)
	if err != nil {
		return 0, 0, 0, err
	}
	defer release()
	busy, walLog, checkpointed, err := walCheckpoint(ctx, db, "NOOP")
	if err != nil {
		return 0, 0, 0, err
	}
	if !lateWALTailAllowsTruncate(busy, walLog, checkpointed, gate.limit()) {
		gate.record(true)
		return 1, walLog, checkpointed, nil
	}
	busy, walLog, checkpointed, err = walCheckpoint(ctx, db, "TRUNCATE")
	if err == nil && busy == 0 {
		// A busy TRUNCATE, such as one a reader on the WAL blocks, did not
		// reset the WAL, so it leaves the escalation where it was.
		gate.record(false)
	}
	return busy, walLog, checkpointed, err
}

// lateWALTailAllowsTruncate reports whether a NOOP checkpoint result shows an
// uncheckpointed tail of at most limit frames. A busy or inconsistent result
// (negative counts, or more checkpointed frames than the log holds) is
// treated as unknown and does not allow it.
func lateWALTailAllowsTruncate(busy, walLog, checkpointed, limit int) bool {
	if busy != 0 || walLog < 0 || checkpointed < 0 || checkpointed > walLog {
		return false
	}
	return walLog-checkpointed <= limit
}

// holdWriteConnection takes writeDB's only connection and returns the
// function that gives it back. Once the holder is queued, every release hands
// the connection to a randomly chosen waiter, so the holder is granted after a
// few transactions rather than never, and no transaction is open on the
// connection while it holds it.
func holdWriteConnection(
	ctx context.Context,
	writeDB *sql.DB,
) (func(), error) {
	conn, err := writeDB.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("hold write connection: %w", err)
	}
	return func() { _ = conn.Close() }, nil
}

// checkpointWALEvery returns a callback that calls run on every invocation,
// with truncate set on every truncateEvery-th one.
func checkpointWALEvery(
	truncateEvery uint64,
	run func(ctx context.Context, truncate bool) error,
) func(context.Context) error {
	var tick atomic.Uint64
	return func(ctx context.Context) error {
		return run(ctx, tick.Add(1)%truncateEvery == 0)
	}
}

// checkpointTick runs a PASSIVE checkpoint, or the PASSIVE-gated TRUNCATE of
// checkpointWALWith when truncate is set.
func checkpointTick(
	ctx context.Context,
	logger *slog.Logger,
	truncate bool,
	checkpoint func(context.Context, string) (int, int, int, error),
) error {
	if truncate {
		return checkpointWALWith(ctx, logger, checkpoint)
	}
	// A blocked PASSIVE attempt recurs every tick; the TRUNCATE tick reports
	// persistent blockage at Warn.
	if _, _, _, err := checkpoint(ctx, "PASSIVE"); err != nil {
		return fmt.Errorf("WAL checkpoint: %w", err)
	}
	return nil
}

// checkpointWALWith drains the WAL without asking SQLite to truncate it while
// a reader still holds an old snapshot. A direct TRUNCATE checkpoint can hold
// SQLite's writer lock while it copies a large WAL, starving import writers.
// PASSIVE does not wait for readers; TRUNCATE is only attempted after PASSIVE
// reports that every WAL frame has already been checkpointed.
func checkpointWALWith(
	ctx context.Context,
	logger *slog.Logger,
	checkpoint func(context.Context, string) (int, int, int, error),
) error {
	return checkpointWALAt(ctx, logger, slog.LevelWarn, checkpoint)
}

// checkpointWALAt is checkpointWALWith reporting a blocked attempt at
// blockedLevel. A caller that retries every few seconds for as long as a
// reader stays pinned passes a level below Warn so the blockage is not logged
// once per attempt.
func checkpointWALAt(
	ctx context.Context,
	logger *slog.Logger,
	blockedLevel slog.Level,
	checkpoint func(context.Context, string) (int, int, int, error),
) error {
	busy, walLog, checkpointed, err := checkpoint(ctx, "PASSIVE")
	if err != nil {
		return fmt.Errorf("WAL checkpoint: %w", err)
	}
	if busy != 0 || walLog != checkpointed {
		logger.Log(
			ctx,
			blockedLevel,
			"WAL checkpoint could not fully complete "+
				"(a database lock prevented draining the WAL); "+
				"will retry next tick",
			"wal_frames", walLog,
			"checkpointed_frames", checkpointed,
		)
		return nil
	}

	busy, walLog, checkpointed, err = checkpoint(ctx, "TRUNCATE")
	if err != nil {
		return fmt.Errorf("WAL truncate: %w", err)
	}
	if busy != 0 {
		logger.Log(
			ctx,
			blockedLevel,
			"WAL checkpoint(TRUNCATE) could not fully complete; "+
				"will retry next tick",
			"wal_frames", walLog,
			"checkpointed_frames", checkpointed,
		)
	}
	return nil
}

// walConversionTimeout bounds how long a node waits for another opener to
// finish converting a freshly created database to WAL. It matches the
// busy_timeout the pragmas set, so contention is given the same budget
// however it is waited on.
const walConversionTimeout = 30 * time.Second

// ensureWALJournalMode puts the database into WAL mode once, before either
// pool is opened.
//
// It is a separate step rather than a _pragma on every connection because
// SQLite takes the rollback-to-WAL transition's exclusive lock without
// consulting the busy handler: "PRAGMA journal_mode=WAL" against a database
// another connection is opening fails immediately with SQLITE_BUSY no matter
// how large busy_timeout is. Running it on every connection therefore turned
// a routine startup race into a failed open, and the caller saw it as
// "ping write database: database is locked".
//
// Doing it once is sufficient because journal mode is persistent -- it lives
// in the database header, not the connection -- so every later connection
// inherits WAL without asking for it. Because the busy handler does not
// apply, waiting has to be explicit, hence the retry.
func ensureWALJournalMode(ctx context.Context, databaseURI string) error {
	db, err := sqlstore.OpenDB(
		"sqlite",
		databaseURI+"?_pragma=busy_timeout(30000)",
		"sqlite",
		false, // one-shot startup helper; not worth tracing
	)
	if err != nil {
		return fmt.Errorf("open SQLite database for WAL conversion: %w", err)
	}
	defer func() {
		_ = db.Close()
	}()
	db.SetMaxOpenConns(1)

	ctx, cancel := context.WithTimeout(ctx, walConversionTimeout)
	defer cancel()

	backoff := 2 * time.Millisecond
	for {
		var mode string
		err := db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode)
		if err == nil {
			if !strings.EqualFold(mode, "wal") {
				return fmt.Errorf(
					"SQLite journal mode is %q after requesting WAL",
					mode,
				)
			}
			return nil
		}
		if !isSQLiteBusy(err) {
			return fmt.Errorf("set SQLite journal mode to WAL: %w", err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf(
				"set SQLite journal mode to WAL: %w (last error: %w)",
				ctx.Err(),
				err,
			)
		case <-time.After(backoff):
		}
		if backoff < 250*time.Millisecond {
			backoff *= 2
		}
	}
}

// isSQLiteBusy reports whether err is the driver's lock-contention error.
// The extended result code carries the reason in its high bits, so compare
// only the primary code.
func isSQLiteBusy(err error) bool {
	var sqliteErr *driversqlite.Error
	if !errors.As(err, &sqliteErr) {
		return false
	}
	switch sqliteErr.Code() & 0xff {
	case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED:
		return true
	default:
		return false
	}
}

// NewSQLStore opens the shared database/sql SQLite implementation.
func NewSQLStore(
	config Config,
	dependencies metadata.ProviderDependencies,
) (*sqlstore.Store, error) {
	store, _, _, err := openSQLStore(config, dependencies)
	return store, err
}

func newProfileSQLStore(
	config Config,
	dependencies metadata.ProviderDependencies,
	profile string,
) (*sqlstore.Store, error) {
	store, _, _, err := openSQLStoreWithDialectProfile(
		config, dependencies, sqlstore.SQLiteDialect(), profile,
	)
	return store, err
}

func openSQLStore(
	config Config,
	dependencies metadata.ProviderDependencies,
) (*sqlstore.Store, *sql.DB, *sql.DB, error) {
	return openSQLStoreWithDialect(
		config, dependencies, sqlstore.SQLiteDialect(),
	)
}

// openSQLStoreWithDialect lets a test substitute a dialect, for example one
// with a small ParameterLimit so chunking is exercised on a few rows.
func openSQLStoreWithDialect(
	config Config,
	dependencies metadata.ProviderDependencies,
	dialect sqlstore.Dialect,
) (*sqlstore.Store, *sql.DB, *sql.DB, error) {
	return openSQLStoreWithDialectProfile(config, dependencies, dialect, "")
}

func openSQLStoreWithDialectProfile(
	config Config,
	dependencies metadata.ProviderDependencies,
	dialect sqlstore.Dialect,
	profile string,
) (*sqlstore.Store, *sql.DB, *sql.DB, error) {
	if config.MaxConnections < 0 {
		return nil, nil, nil, errors.New(
			"SQLite maxConnections must not be negative",
		)
	}
	if config.VacuumIntervalSeconds > maxVacuumIntervalSeconds {
		return nil, nil, nil, fmt.Errorf(
			"SQLite vacuumIntervalSeconds exceeds maximum %d",
			maxVacuumIntervalSeconds,
		)
	}
	memorySizes, err := resolveSQLiteMemorySizes(
		config,
		dependencies.StorageMode,
		profile,
		hostMemoryBytes(),
	)
	if err != nil {
		return nil, nil, nil, err
	}
	dataDir := ResolveDataDir(config, dependencies.DataDir)
	maxConnections := dependencies.MaxConnections
	if config.MaxConnections > 0 {
		maxConnections = config.MaxConnections
	}
	if maxConnections <= 0 {
		maxConnections = DefaultMaxConnections
	}
	registry, err := migrations.SQLiteRegistry()
	if profile != "" {
		registry, err = migrations.IndexerProfileRegistry(
			profile,
			dialect.Name(),
		)
	}
	if err != nil {
		return nil, nil, nil, err
	}

	var (
		writeDB             *sql.DB
		readDB              *sql.DB
		locker              migrations.Locker
		prepare             func(context.Context) error
		diskSizeFunc        func() (int64, error)
		maintenance         func(context.Context) error
		vacuum              func(context.Context) error
		vacuumInterval      time.Duration
		checkpoint          func(context.Context) error
		bulkCheckpoint      func(context.Context) error
		migrationCheckpoint func(context.Context) error
		backupTo            func(context.Context, string) error
		restoreFrom         func(context.Context, string) error
		databasePath        string
		readConnEpoch       *sqlstore.ConnEpoch
	)
	if dataDir == "" {
		dsn := fmt.Sprintf(
			"file:dingo_sqlstore_%d?mode=memory&cache=shared"+
				"&_pragma=busy_timeout(30000)&_pragma=foreign_keys(1)",
			sharedMemoryDBSequence.Add(1),
		)
		writeDB, err = sqlstore.OpenGuardedDB(
			"sqlite", dsn, "sqlite", dependencies.TracingEnabled,
			dependencies.StatementGuard,
		)
		if err != nil {
			return nil, nil, nil, err
		}
		readDB = writeDB
		writeDB.SetMaxOpenConns(maxConnections)
		writeDB.SetMaxIdleConns(maxConnections)
		locker = migrations.NewProcessLocker()
	} else {
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			return nil, nil, nil, fmt.Errorf(
				"create SQLite metadata directory: %w",
				err,
			)
		}
		databasePath = filepath.Join(dataDir, "metadata.sqlite")
		// Build a proper file URI so ?, #, %, and other URI-reserved
		// characters in the configured data directory remain part of the
		// filename instead of being interpreted as DSN options/fragments.
		databaseURI := sqliteFileURI(databasePath)
		writeDB, err = sqlstore.OpenGuardedDB(
			"sqlite",
			fmt.Sprintf(
				"%s?_txlock=immediate%s%s%s",
				databaseURI,
				sqliteCommonPragmas,
				sqliteWritePragmas,
				sqliteMemoryPragmas(memorySizes.writeCacheMb, memorySizes.mmapMb),
			),
			"sqlite",
			dependencies.TracingEnabled,
			dependencies.StatementGuard,
		)
		if err != nil {
			return nil, nil, nil, err
		}
		readConnEpoch = &sqlstore.ConnEpoch{}
		readDB, err = sqlstore.OpenRetirableDB(
			"sqlite",
			fmt.Sprintf(
				"%s?mode=ro%s%s%s",
				databaseURI,
				sqliteCommonPragmas,
				sqliteReadPragmas,
				sqliteMemoryPragmas(memorySizes.readCacheMb, memorySizes.mmapMb),
			),
			"sqlite",
			dependencies.TracingEnabled,
			dependencies.StatementGuard,
			readConnEpoch,
		)
		if err != nil {
			_ = writeDB.Close()
			return nil, nil, nil, err
		}
		writeDB.SetMaxOpenConns(1)
		writeDB.SetMaxIdleConns(1)
		// A profile store belongs to a core node and no read of it needs a
		// second connection while holding one, so it defaults to one.
		readConnections := maxConnections
		if profile != "" && config.MaxConnections == 0 {
			readConnections = 1
		}
		readDB.SetMaxOpenConns(readConnections)
		readDB.SetMaxIdleConns(readConnections)
		memoryLogger := dependencies.Logger
		if memoryLogger == nil {
			memoryLogger = slog.Default()
		}
		prepare = func(ctx context.Context) error {
			if err := ensureWALJournalMode(ctx, databaseURI); err != nil {
				return err
			}
			// The database file exists now, so the read-only pool can open.
			// A failed read-back must not stop the node from starting.
			if err := reportSQLiteMemory(
				ctx, memoryLogger, writeDB, readDB, memorySizes,
			); err != nil {
				memoryLogger.Warn(
					"could not read back SQLite memory settings",
					"error", err,
				)
			}
			return nil
		}
		locker = migrations.NewFileLocker(databasePath + ".migrate.lock")
		diskSizeFunc = sqliteDiskSize(databaseURI, databasePath)
		vacuum, vacuumInterval, err = sqliteVacuum(
			writeDB,
			config.VacuumIntervalSeconds,
		)
		if err != nil {
			_ = readDB.Close()
			_ = writeDB.Close()
			return nil, nil, nil, err
		}
		checkpointLogger := dependencies.Logger
		if checkpointLogger == nil {
			checkpointLogger = slog.Default()
		}
		checkpoint = checkpointWAL(databaseURI, writeDB, checkpointLogger)
		bulkCheckpoint = passiveCheckpointWAL(databaseURI, checkpointLogger)
		migrationCheckpoint = migrationCheckpointWAL(
			databaseURI, databasePath, checkpointLogger,
			migrationCheckpointInterval, migrationCheckpointMinWAL,
		)
		backupTo = func(ctx context.Context, dstPath string) error {
			return backupSQLite(ctx, databasePath, dataDir, dstPath)
		}
		restoreFrom = func(ctx context.Context, srcPath string) error {
			return restoreSQLite(ctx, dataDir, srcPath)
		}
	}

	store, err := sqlstore.New(sqlstore.Config{
		GenesisStakingEmpty: dependencies.GenesisStakingEmpty,
		SQLitePath:          databasePath,
		// modernc prepares eagerly; runtime probing remains on the active Tx.
		SQLiteOverlayInsertRows: sqlstore.MaxSQLiteOverlayInsertRows,
		WriteDB:                 writeDB,
		ReadDB:                  readDB,
		ReadConnEpoch:           readConnEpoch,
		Dialect:                 dialect,
		Logger:                  dependencies.Logger,
		StorageMode:             dependencies.StorageMode,
		IndexerProfile:          profile,
		Migrations:              registry,
		MigrationLocker:         locker,
		Prepare:                 prepare,
		DiskSize:                diskSizeFunc,
		Maintenance:             maintenance,
		MaintenanceInterval:     24 * time.Hour,
		Vacuum:                  vacuum,
		VacuumInterval:          vacuumInterval,
		Checkpoint:              checkpoint,
		BulkCheckpoint:          bulkCheckpoint,
		MigrationCheckpoint:     migrationCheckpoint,
		CheckpointInterval:      checkpointInterval,
		BackupTo:                backupTo,
		RestoreFrom:             restoreFrom,
		PromRegistry:            dependencies.PromRegistry,
	})
	if err != nil {
		if readDB != writeDB {
			_ = readDB.Close()
		}
		_ = writeDB.Close()
		return nil, nil, nil, err
	}
	if dataDir != "" && dependencies.PromRegistry != nil {
		registerSQLiteFileMetrics(
			dependencies.PromRegistry,
			databasePath,
			store,
		)
	}
	return store, writeDB, readDB, nil
}

// sqliteDiskSizeQueryTimeout bounds the page_count/page_size PRAGMA reads
// below, so a Prometheus scrape of dingo_database_sql_disk_bytes cannot
// stall indefinitely behind a slow or wedged connection.
const sqliteDiskSizeQueryTimeout = 5 * time.Second

// sqliteDiskSize returns a Store.DiskSize callback that opens a dedicated
// connection fresh for each call and closes it immediately after -- never
// against writeDB or readDB. This mirrors checkpointWAL's own dedicated
// connection above. An earlier version queried readDB directly: one gauge
// read left a connection idled back into that shared pool indefinitely
// (no idle timeout on either pool; the read pool's five-minute lifetime still
// outlasts a gauge interval), confirmed by
// inspecting readDB's own sql.DB.Stats().OpenConnections after a single
// DiskSize() call (see TestDiskSizeDoesNotLeaveReadDBConnectionOpen). Against
// live containers running the perf branch,
// checkpointWAL's PRAGMA wal_checkpoint(TRUNCATE) logged busy=1 on
// essentially every tick from shortly after startup onward, and an external,
// independently-opened `sqlite3 metadata.sqlite "PRAGMA
// wal_checkpoint(TRUNCATE)"` reproduced the identical busy=1 result --
// confirming a real, OS-level WAL condition rather than an artifact of this
// process's own bookkeeping. Moving this gauge onto its own dedicated,
// immediately-closed connection made the warnings stop and the observed
// on-disk -wal file shrink (~130MB down to ~55MB on the affected instance).
//
// That correlation is real; the exact mechanism it goes through is not
// pinned down. SQLite's own documentation for wal_checkpoint says
// RESTART/TRUNCATE block only on an active writer or a reader still on an
// old snapshot, not on a connection that is merely idle in a pool, so "a
// merely-attached idle connection blocks TRUNCATE" is not the isolated
// cause; production readDB traffic is far higher-concurrency than a single
// idle connection, and the true trigger there was not identified further.
// The dedicated-connection design stands on the production before/after
// observation and on matching checkpointWAL's already-established pattern,
// independent of a fully isolated microscopic explanation.
//
// Unlike checkpointWAL (which only ever runs PRAGMA wal_checkpoint, an
// operation with no meaningful "read-only" mode), this gauge's two PRAGMA
// reads are opened with mode=ro, matching readDB's own read-only DSN: it
// never has a reason to write, and read-only fails closed instead of
// silently taking a write-capable connection if that ever changes.
func sqliteDiskSize(
	databaseURI string,
	databasePath string,
) func() (int64, error) {
	return func() (int64, error) {
		ctx, cancel := context.WithTimeout(
			context.Background(),
			sqliteDiskSizeQueryTimeout,
		)
		defer cancel()
		db, err := sqlstore.OpenDB(
			"sqlite",
			fmt.Sprintf(
				"%s?mode=ro&_pragma=busy_timeout(%d)",
				databaseURI,
				sqliteDiskSizeQueryTimeout.Milliseconds(),
			),
			"sqlite",
			false, // short-lived per-call connection; not worth tracing
		)
		if err != nil {
			return 0, fmt.Errorf("open SQLite disk size connection: %w", err)
		}
		defer func() {
			_ = db.Close()
		}()
		db.SetMaxOpenConns(1)

		var pageCount, pageSize int64
		if err := db.QueryRowContext(ctx, "PRAGMA page_count").
			Scan(&pageCount); err != nil {
			return 0, fmt.Errorf("SQLite page count: %w", err)
		}
		if err := db.QueryRowContext(ctx, "PRAGMA page_size").
			Scan(&pageSize); err != nil {
			return 0, fmt.Errorf("SQLite page size: %w", err)
		}
		total := pageCount * pageSize
		for _, path := range []string{
			databasePath,
			databasePath + "-wal",
			databasePath + "-shm",
		} {
			info, err := os.Stat(path)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					continue
				}
				return 0, fmt.Errorf("stat SQLite file %s: %w", path, err)
			}
			if path == databasePath {
				if info.Size() > total {
					total = info.Size()
				}
			} else {
				total += info.Size()
			}
		}
		return total, nil
	}
}

// sqliteFileURI converts an OS path to the file URI form expected by SQLite.
// Windows volume paths need an extra leading slash (file:///C:/...), while
// URL.String handles escaping reserved characters in either form.
func sqliteFileURI(databasePath string) string {
	if !filepath.IsAbs(databasePath) {
		if absolutePath, err := filepath.Abs(databasePath); err == nil {
			databasePath = absolutePath
		}
	}
	path := filepath.ToSlash(databasePath)
	if filepath.VolumeName(databasePath) != "" &&
		!strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return (&url.URL{Scheme: "file", Path: path}).String()
}

const (
	// migrationCheckpointInterval is the minimum spacing between WAL reset
	// attempts during a backfill.
	migrationCheckpointInterval = 2 * time.Second
	// migrationCheckpointMinWAL is the -wal size below which a backfill does
	// not attempt a reset.
	migrationCheckpointMinWAL int64 = 64 << 20
)

// migrationCheckpointWAL cooperates with the backfill writer at its commit
// boundary. A background PASSIVE checkpoint cannot force the next writer to
// rewind the WAL when transactions are continuously queued.
func migrationCheckpointWAL(
	databaseURI, databasePath string,
	logger *slog.Logger,
	interval time.Duration,
	minBytes int64,
) func(context.Context) error {
	var last time.Time
	return func(ctx context.Context) error {
		if time.Since(last) < interval {
			return nil
		}
		last = time.Now()
		info, err := os.Stat(databasePath + "-wal")
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("stat migration WAL: %w", err)
		}
		if info.Size() < minBytes {
			return nil
		}
		db, err := openMaintenanceDB(databaseURI, 0)
		if err != nil {
			return migrationCheckpointError(ctx, err)
		}
		defer func() { _ = db.Close() }()
		err = checkpointWALAt(ctx, logger, slog.LevelDebug, func(ctx context.Context, mode string) (int, int, int, error) {
			var busy, log, copied int
			err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint("+mode+")").Scan(&busy, &log, &copied)
			return busy, log, copied, err
		})
		return migrationCheckpointError(ctx, err)
	}
}

// Background PASSIVE work may already own the checkpoint lock. Contention is
// best-effort maintenance, whereas cancellation and storage errors stop startup.
func migrationCheckpointError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if isSQLiteBusy(err) {
		return nil
	}
	return err
}
