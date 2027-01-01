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

// Package sqlitebulk bounds SQLite's incremental memory during storage work
// that may process an entire table in one statement. A small page cache bounds
// each sorter, and a bounded number of sorter worker threads shortens large
// index builds. Each worker's sort buffer is sized from the capped cache, so
// sort memory stays bounded by roughly (threads+1) times the cache size.
package sqlitebulk

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"time"
)

const (
	maxCacheKiB          = 16 * 1024
	fileTempStore        = 1
	maxWorkerThreads     = 4
	pragmaRestoreTimeout = 5 * time.Second
)

type pragma struct {
	name     string
	previous int64
	bounded  int64
}

// Run gives run a disk-backed temporary store and a small page cache on a
// pinned SQLite connection. A CREATE INDEX sorter bases its spill threshold
// on the connection cache size. Disabling mmap limits the other mappings held
// while the table is scanned. Sorter workers are limited to one less than
// runtime.GOMAXPROCS and at most maxWorkerThreads, so a process limited to one
// CPU sorts on the calling thread alone. Unless set explicitly, GOMAXPROCS
// defaults to a container's CPU limit, where the host CPU count does not. The
// caller must start any transactions inside run and finish them before
// returning.
//
// Normal write connections use an in-memory statement journal. Restore their
// settings before releasing the connection, even if the bulk work was
// canceled. A connection that cannot be restored must leave the pool.
func Run(ctx context.Context, conn *sql.Conn, run func() error) (err error) {
	settings, err := connectionPragmas(ctx, conn)
	if err != nil {
		return err
	}
	attempted := make([]pragma, 0, len(settings))
	defer func() {
		if len(attempted) == 0 {
			return
		}
		// The operation may have failed because its context was canceled.
		restoreCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			pragmaRestoreTimeout,
		)
		defer cancel()
		var restoreErr error
		for _, p := range slices.Backward(attempted) {
			restoreErr = errors.Join(
				restoreErr,
				setPragma(restoreCtx, conn, p.name, p.previous),
			)
		}
		if restoreErr != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			err = errors.Join(
				err,
				fmt.Errorf("restore SQLite bulk settings: %w", restoreErr),
			)
		}
	}()
	for _, p := range settings {
		if p.previous == p.bounded {
			continue
		}
		attempted = append(attempted, p)
		if err := setPragma(ctx, conn, p.name, p.bounded); err != nil {
			return err
		}
	}
	return run()
}

func connectionPragmas(ctx context.Context, conn *sql.Conn) ([]pragma, error) {
	settings := []pragma{
		{name: "temp_store", bounded: fileTempStore},
		{name: "cache_size", bounded: -maxCacheKiB},
		{name: "mmap_size", bounded: 0},
		{name: "threads", bounded: workerThreads(runtime.GOMAXPROCS(0))},
	}
	for i := range settings {
		p := &settings[i]
		err := conn.QueryRowContext(ctx, "PRAGMA "+p.name).Scan(&p.previous)
		switch {
		case err == nil:
		case p.name == "mmap_size" && errors.Is(err, sql.ErrNoRows):
			// Memory databases and builds without mmap have no mapping.
			continue
		default:
			return nil, fmt.Errorf(
				"read SQLite %s for bulk write: %w",
				p.name,
				err,
			)
		}
	}
	temp := &settings[0]
	if err := preserveExistingTempObjects(ctx, conn, temp); err != nil {
		return nil, err
	}
	cache := &settings[1]
	if cache.previous > 0 {
		var pageSize int64
		if err := conn.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil {
			return nil, fmt.Errorf(
				"read SQLite page size for bulk write: %w",
				err,
			)
		}
		if pageSize > 0 && cache.previous <= maxCacheKiB*1024/pageSize {
			cache.bounded = cache.previous
		}
	} else if cache.previous >= cache.bounded {
		// Negative values are already sizes in KiB; keep a smaller cache.
		cache.bounded = cache.previous
	}
	return settings, nil
}

// workerThreads is the sorter worker limit for a process that may use cpus
// CPUs, leaving one for the thread running the statement.
func workerThreads(cpus int) int64 {
	return int64(max(0, min(maxWorkerThreads, cpus-1)))
}

func preserveExistingTempObjects(
	ctx context.Context,
	conn *sql.Conn,
	temp *pragma,
) error {
	var memoryOnly, memoryDefault bool
	if err := conn.QueryRowContext(ctx,
		"SELECT sqlite_compileoption_used('TEMP_STORE=3'), sqlite_compileoption_used('TEMP_STORE=2')",
	).Scan(&memoryOnly, &memoryDefault); err != nil {
		return fmt.Errorf("read SQLite temporary storage policy: %w", err)
	}
	if memoryOnly {
		return errors.New(
			"SQLite bulk writes require a build that can spill temporary data to disk",
		)
	}
	if temp.previous == 0 && !memoryDefault {
		// The default already uses disk. Leave it alone to preserve any
		// temp objects belonging to a caller of the migration runner.
		temp.bounded = temp.previous
	}
	if temp.previous == temp.bounded {
		return nil
	}
	// Changing temp_store discards the connection's temporary schema.
	var hasTemps bool
	if err := conn.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM temp.sqlite_schema)").Scan(&hasTemps); err != nil {
		return fmt.Errorf("check SQLite temporary schema: %w", err)
	}
	if hasTemps {
		return errors.New(
			"SQLite bulk write cannot switch temporary storage while temporary schema objects exist",
		)
	}
	return nil
}

func setPragma(
	ctx context.Context,
	conn *sql.Conn,
	name string,
	value int64,
) error {
	// Names come from the fixed pragma list above.
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA %s = %d", name, value)); err != nil {
		return fmt.Errorf("set SQLite %s for bulk write: %w", name, err)
	}
	return nil
}
