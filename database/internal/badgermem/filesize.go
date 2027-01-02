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

import "math"

// default32BitFileSize is the largest default value-log or memtable size on a
// 32-bit platform. Badger maps each file at twice its size, keeps several
// memtables per store, and dingo opens several stores in an address space of
// at most 4 GiB.
const default32BitFileSize = 64 << 20

// MaxFileSize returns the largest ValueLogFileSize or MemTableSize badger can
// map on a platform whose int has intSize bits: it maps the value log and the
// memtable file at twice the configured size, converted to int.
func MaxFileSize(intSize int) int64 {
	return math.MaxInt64 >> (64 - intSize) / 2
}

// DefaultFileSize returns the value-log or memtable size to use by default,
// lowering size on a 32-bit platform.
func DefaultFileSize(intSize int, size int64) int64 {
	if intSize < 64 {
		return min(size, default32BitFileSize)
	}
	return size
}
