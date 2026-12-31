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

package diskspace

import (
	"errors"
	"math"
)

// statfsInt covers the integer types statfs reports block counts and sizes
// in across the supported platforms.
type statfsInt interface {
	~int32 | ~int64 | ~uint32 | ~uint64
}

// blockBytes returns the bytes in blocks blocks of size bytes. A negative
// count, which FreeBSD reports once usage passes the space kept for root,
// leaves no space for other writers, so it counts as none.
func blockBytes[B, S statfsInt](blocks B, size S) (uint64, error) {
	if size <= 0 {
		return 0, errors.New("filesystem reported an invalid block size")
	}
	if blocks <= 0 {
		return 0, nil
	}
	b, sz := uint64(blocks), uint64(size) // #nosec G115 -- both positive here
	if b > math.MaxUint64/sz {
		return math.MaxUint64, nil
	}
	return b * sz, nil
}
