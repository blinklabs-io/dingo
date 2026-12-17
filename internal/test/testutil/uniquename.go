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

package testutil

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync/atomic"
)

var uniqueNameCounter atomic.Uint64

// uniqueNameProcessID distinguishes this test binary from others running
// against the same database server; the counter distinguishes calls within it.
var uniqueNameProcessID = func() string {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("testutil.UniqueName: reading random bytes: %v", err))
	}
	return hex.EncodeToString(b)
}()

// maxUniqueNameLen is PostgreSQL's identifier limit, which bounds database,
// schema, and role names there and is tighter than MySQL's 64-byte database
// limit.
const maxUniqueNameLen = 63

// UniqueName returns prefix plus a suffix that is unique across goroutines and
// across test binaries sharing one database server. The result is lowercase
// letters, digits, and underscores, so it is safe unquoted, and fits within
// PostgreSQL's 63-byte identifier limit. prefix must be a short lowercase
// identifier; UniqueName panics if the result would be too long. The suffix
// adds 15 to 34 bytes, so a MySQL user name, limited to 32 bytes, needs a
// prefix of a few characters.
func UniqueName(prefix string) string {
	name := fmt.Sprintf(
		"%s_%s_%d", prefix, uniqueNameProcessID, uniqueNameCounter.Add(1),
	)
	if len(name) > maxUniqueNameLen {
		panic(fmt.Sprintf(
			"testutil.UniqueName: %q exceeds %d bytes", name, maxUniqueNameLen,
		))
	}
	return name
}
