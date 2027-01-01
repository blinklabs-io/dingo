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

package badgermem

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/internal/dirlock"
	"github.com/dgraph-io/badger/v4"
)

// memTableFileExt is the suffix of Badger's memtable write-ahead files.
const memTableFileExt = ".mem"

// memTableScanChunk is the read size of the backward scan in walDataEnd.
const memTableScanChunk = 1 << 20

// walDataEnd returns the offset just past the last non-zero byte of the
// write-ahead file at path. Badger creates the file at twice the memtable and
// leaves the unwritten tail zero, so this bounds the records it holds.
func walDataEnd(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	buf := make([]byte, memTableScanChunk)
	for end := info.Size(); end > 0; {
		start := max(0, end-memTableScanChunk)
		chunk := buf[:end-start]
		if _, err := f.ReadAt(chunk, start); err != nil {
			return 0, err
		}
		for i, b := range slices.Backward(chunk) {
			if b != 0 {
				return start + int64(i) + 1, nil
			}
		}
		end = start
	}
	return 0, nil
}

// largestWALData returns the largest walDataEnd of the memtable write-ahead
// files in dir, zero when there is none.
func largestWALData(dir string) (int64, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var largest int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), memTableFileExt) {
			continue
		}
		end, err := walDataEnd(filepath.Join(dir, e.Name()))
		if err != nil {
			return 0, err
		}
		largest = max(largest, end)
	}
	return largest, nil
}

// RecoverMemTables replays and flushes the memtable write-ahead files a
// shutdown that was not clean left in dir, when opts sets a memtable too
// small to replay them.
//
// Badger replays each file into an arena sized from the memtable setting and
// ends the process with "Arena too small" when the replayed entries do not
// fit. An entry takes more arena than file because of its skiplist node: on
// average up to about 2.3 times its write-ahead record, for a one-byte key
// and an empty value. Badger's arena is 1.3 times the memtable, so a memtable
// of twice the data holds 2.6 times it. A replay also truncates the file to
// its records, so a file is not always larger than its data. The store is
// opened once with the memtable at twice the largest file's data and closed,
// which flushes the replayed memtables and deletes the files; the caller then
// opens it at opts.
func RecoverMemTables(
	opts badger.Options,
	notify Notify,
	log *slog.Logger,
) error {
	data, err := largestWALData(opts.Dir)
	if err != nil {
		return err
	}
	size := 2 * data
	if size <= opts.MemTableSize {
		return nil
	}
	log.Info(
		"replaying memtable write-ahead files for a smaller memtable",
		"dir", opts.Dir,
		"wal_data_bytes", data,
		"recovery_memtable_bytes", size,
		"memtable_bytes", opts.MemTableSize,
	)
	db, _, err := OpenNotify(opts.WithMemTableSize(size), notify)
	if err != nil {
		return fmt.Errorf("recover write-ahead files: %w", err)
	}
	err = db.Close()
	if !dirlock.WaitRelease(opts.Dir, dirlock.ReleaseTimeout) {
		log.Warn(
			"badger directory lock still held after close",
			"dir", opts.Dir,
			"waited", dirlock.ReleaseTimeout,
		)
	}
	if err != nil {
		return fmt.Errorf("recover write-ahead files: %w", err)
	}
	return nil
}
