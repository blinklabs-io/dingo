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

package badgerutxo_test

import (
	"runtime/debug"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/stretchr/testify/require"
)

// A store opened without sizes keeps its memtables and block cache within the
// Go memory limit, and keeps configured sizes.
func TestOpenSizesStoreFromGoMemoryLimit(t *testing.T) {
	// Not t.Parallel: sets the process-wide Go memory limit.
	const limit = 256 << 20
	previous := debug.SetMemoryLimit(limit)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })

	s, err := badgerutxo.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.EqualValues(t, limit/16, s.BadgerOptionsForTest().MemTableSize)
	require.EqualValues(t, limit/8, s.BadgerOptionsForTest().BlockCacheSize)
	require.Equal(t, options.None, s.BadgerOptionsForTest().Compression)

	explicit, err := badgerutxo.Open(
		t.TempDir(),
		badgerutxo.WithMemTableSize(32<<20),
		badgerutxo.WithBlockCacheSize(64<<20),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, explicit.Close()) })
	require.EqualValues(t, 32<<20, explicit.BadgerOptionsForTest().MemTableSize)
	require.EqualValues(
		t,
		64<<20,
		explicit.BadgerOptionsForTest().BlockCacheSize,
	)

	// A limit that leaves Badger's memtable alone leaves compression too.
	debug.SetMemoryLimit(64 << 30)
	roomy, err := badgerutxo.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, roomy.Close()) })
	require.Equal(t, options.Snappy, roomy.BadgerOptionsForTest().Compression)
}

// A store written with compressed tables opens and reads under a memory limit
// that writes them uncompressed.
func TestOpenReadsCompressedStoreUnderGoMemoryLimit(t *testing.T) {
	// Not t.Parallel: sets the process-wide Go memory limit.
	dir := t.TempDir()
	writer, err := badgerutxo.Open(dir)
	require.NoError(t, err)
	// The reopen needs the directory, so the writer closes before it; the
	// cleanup closes it only when a failed write stopped the test first.
	writerOpen := true
	t.Cleanup(func() {
		if writerOpen {
			require.NoError(t, writer.Close())
		}
	})
	inlineRows.write(t, writer)
	writerOpen = false
	require.NoError(t, writer.Close())

	previous := debug.SetMemoryLimit(256 << 20)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })
	s, err := badgerutxo.Open(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	inlineRows.require(t, s)
}
