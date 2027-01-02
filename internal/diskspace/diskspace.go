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

// Package diskspace keeps Badger from writing to a filesystem that is about to
// fill. Badger writes its memtable and value logs through memory maps, so a
// page the filesystem cannot allocate raises SIGBUS, which no caller can
// recover, instead of failing a system call.
package diskspace

import (
	"errors"
	"fmt"
)

// ErrFull reports that a filesystem has too little free space to take more
// writes.
var ErrFull = errors.New("disk is full")

// Reserve is the free space a Badger store with memtables of memTableSize bytes
// keeps: the size of the memory-mapped file Badger creates for one memtable's
// write-ahead log, which also covers flushing that memtable to a table.
func Reserve(memTableSize int64) uint64 {
	// #nosec G115 -- clamped to non-negative.
	return 2 * uint64(max(memTableSize, 0))
}

// Check returns an error wrapping ErrFull when the filesystem holding dir has
// less than reserve bytes free according to available. A probe that fails
// passes: it says nothing about the free space.
func Check(
	available func(string) (uint64, error),
	dir string,
	reserve uint64,
) error {
	free, err := available(dir)
	if err != nil || free >= reserve {
		return nil //nolint:nilerr // an unreadable filesystem is not a full one
	}
	return fmt.Errorf(
		"%w: %d bytes free in %s, below the %d byte reserve",
		ErrFull, free, dir, reserve,
	)
}
