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
	"math"
	"runtime/debug"
)

// Under a Go soft memory limit, Badger's memtables and block cache take these
// shares of it. A store holds up to six memtables (the active one and five
// waiting to flush), each in an arena somewhat larger than the memtable.
const (
	memTableLimitDivisor   = 16
	blockCacheLimitDivisor = 8
	// minLimitedMemTableSize keeps Badger's largest transaction, 15% of the
	// memtable, above the 1 MiB value threshold.
	minLimitedMemTableSize = 8 << 20
)

// MemTableSize returns the memtable size to use for a default of size: size
// itself unless a Go soft memory limit is set (GOMEMLIMIT) and size exceeds
// that limit's share.
func MemTableSize(size int64) int64 {
	limit := debug.SetMemoryLimit(-1)
	if limit == math.MaxInt64 {
		return size
	}
	return min(size, max(limit/memTableLimitDivisor, minLimitedMemTableSize))
}

// BlockCacheSize is MemTableSize for a block cache default.
func BlockCacheSize(size int64) int64 {
	limit := debug.SetMemoryLimit(-1)
	if limit == math.MaxInt64 {
		return size
	}
	return min(size, limit/blockCacheLimitDivisor)
}
