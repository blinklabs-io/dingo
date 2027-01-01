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

package leiosdb

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestOpenLowersDefaultValueLogOn32Bit checks that a store opened without an
// explicit value-log size maps a 64 MiB log on a 32-bit build.
func TestOpenLowersDefaultValueLogOn32Bit(t *testing.T) {
	t.Parallel()
	if strconv.IntSize == 64 {
		t.Skip("requires a 32-bit build")
	}
	dir := t.TempDir()
	store, err := Open(Options{DataDir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	info, err := os.Stat(filepath.Join(dir, SubdirName, "000001.vlog"))
	require.NoError(t, err)
	// Badger preallocates twice the configured value-log size.
	require.Equal(t, int64(128<<20), info.Size())
}
