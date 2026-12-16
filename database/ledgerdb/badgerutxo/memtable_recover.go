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
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"

	"github.com/blinklabs-io/dingo/database/internal/badgermem"
	"github.com/dgraph-io/badger/v4"
)

// memTableFileExt is the suffix of Badger's memtable write-ahead files.
const memTableFileExt = ".mem"

// largestMemTableFile returns the size of the largest memtable write-ahead
// file in dir, zero when there is none.
func largestMemTableFile(dir string) (int64, error) {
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
		info, err := e.Info()
		if err != nil {
			return 0, err
		}
		largest = max(largest, info.Size())
	}
	return largest, nil
}

// recoverMemTables replays and flushes the memtable write-ahead files a
// shutdown that was not clean left in dir, when opts sets a memtable smaller
// than the largest of them.
//
// Badger replays each file into an arena sized from the memtable setting and
// ends the process with "Arena too small" when the file holds more than that
// arena. A file holds no more than its own size, so a file larger than the
// new setting may not fit it. The store is opened once with the memtable set
// to the file's size, which holds it, and closed, which flushes the replayed
// memtable and deletes the file; the caller then opens it at opts.
func recoverMemTables(
	opts badger.Options,
	notify badgermem.Notify,
	log *slog.Logger,
) error {
	largest, err := largestMemTableFile(opts.Dir)
	if err != nil {
		return err
	}
	if largest <= opts.MemTableSize {
		return nil
	}
	log.Info(
		"replaying memtable write-ahead files at their own size before opening",
		"dir", opts.Dir,
		"wal_bytes", largest,
		"memtable_bytes", opts.MemTableSize,
	)
	db, _, err := badgermem.OpenNotify(opts.WithMemTableSize(largest), notify)
	if err != nil {
		return fmt.Errorf("recover write-ahead files: %w", err)
	}
	if err := closeDB(db, log); err != nil {
		return fmt.Errorf("recover write-ahead files: %w", err)
	}
	return nil
}
