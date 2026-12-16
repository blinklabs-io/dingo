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

package utxoset_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/stretchr/testify/require"
)

// memTableFileSize returns the size of the memtable file Badger maps in dir,
// which is twice the configured memtable size.
func memTableFileSize(t *testing.T, dir string) int64 {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.mem"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	info, err := os.Stat(files[0])
	require.NoError(t, err)
	return info.Size()
}

func TestOpenAppliesTheConfiguredMemTableSize(t *testing.T) {
	t.Parallel()
	for _, size := range []int64{6990507, 12 << 20} {
		dir := t.TempDir()
		set, err := utxoset.Open(utxoset.Config{Dir: dir, MemTableSize: size})
		require.NoError(t, err)
		require.Equal(t, 2*size, memTableFileSize(t, dir))
		require.NoError(t, set.Close())
	}
}

func TestOpenResolvesTheStoreSizes(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{
		Dir:            t.TempDir(),
		MemTableSize:   12 << 20,
		BlockCacheSize: 5 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	memTable, blockCache := set.StoreSizesForTest()
	require.Equal(t, int64(12<<20), memTable)
	require.Equal(t, int64(5<<20), blockCache)

	// Unset sizes keep the package defaults, which are Badger's when zero.
	unset, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = unset.Close() })
	memTable, blockCache = unset.StoreSizesForTest()
	require.Equal(t, utxoset.DefaultMemTableSize, memTable)
	require.Equal(t, utxoset.DefaultBlockCacheSize, blockCache)
}

// Badger refuses a memtable whose transaction limit, 15% of it, is below its
// 1 MiB value threshold; the configuration minimum is the smallest that opens.
func TestOpenRefusesAMemTableBelowBadgersMinimum(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{
		Dir: t.TempDir(), MemTableSize: 6990506,
	})
	if err == nil {
		_ = set.Close()
	}
	require.ErrorContains(t, err, "Valuethreshold")
}

// A re-import's scratch set opens with the live set's sizes, not Badger's.
func TestScratchSetOpensWithTheLiveSetSizes(t *testing.T) {
	t.Parallel()
	set := openCheckpointSet(t, utxoset.Config{
		MemTableSize:   12 << 20,
		BlockCacheSize: 5 << 20,
	})
	scratch, err := set.NewScratchForTest(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = scratch.Close() })
	memTable, blockCache := scratch.StoreSizesForTest()
	require.Equal(t, int64(12<<20), memTable)
	require.Equal(t, int64(5<<20), blockCache)
}

// A checkpoint check loads the checkpoint into a scratch store opened with
// the set's sizes: a memtable Badger refuses fails the check.
func TestCheckpointCheckOpensWithTheSetSizes(t *testing.T) {
	t.Parallel()
	set := openCheckpointSet(t, utxoset.Config{})
	applyRange(t, set, 2, 2)
	cp, err := set.WriteCheckpoint(t.Context())
	require.NoError(t, err)
	tip, err := set.ValidateCheckpointForTest(t.Context(), cp)
	require.NoError(t, err)
	require.Equal(t, uint64(2), tip.Slot)

	set.SetStoreSizesForTest(6990506, 0)
	_, err = set.ValidateCheckpointForTest(t.Context(), cp)
	require.ErrorContains(t, err, "Valuethreshold")
}
