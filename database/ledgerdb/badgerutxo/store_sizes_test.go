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
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/database/internal/badgermem"
	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestOpenAppliesTheMemTableAndBlockCacheSizes(t *testing.T) {
	t.Parallel()
	s, err := badgerutxo.Open(
		t.TempDir(),
		badgerutxo.WithMemTableSize(12<<20),
		badgerutxo.WithBlockCacheSize(5<<20),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	opts := s.BadgerOptionsForTest()
	require.Equal(t, int64(12<<20), opts.MemTableSize)
	require.Equal(t, int64(5<<20), opts.BlockCacheSize)
}

func TestOpenKeepsBadgerDefaultSizesWhenUnset(t *testing.T) {
	t.Parallel()
	s, err := badgerutxo.Open(
		t.TempDir(),
		badgerutxo.WithMemTableSize(0),
		badgerutxo.WithBlockCacheSize(0),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	opts := s.BadgerOptionsForTest()
	defaults := badger.DefaultOptions(t.TempDir())
	require.Equal(t, defaults.MemTableSize, opts.MemTableSize)
	require.Equal(t, defaults.BlockCacheSize, opts.BlockCacheSize)
}

func TestOpenRejectsAMemTableBadgerCannotMap(t *testing.T) {
	t.Parallel()
	_, err := badgerutxo.Open(
		t.TempDir(),
		badgerutxo.WithMemTableSize(badgermem.MaxFileSize(strconv.IntSize)+1),
	)
	require.ErrorContains(t, err, "memTableSize")
}

func TestOpenBoundsTheValueLogForThePlatform(t *testing.T) {
	t.Parallel()
	s, err := badgerutxo.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	want := int64(1<<30 - 1)
	if strconv.IntSize == 32 {
		want = 64 << 20
	}
	require.Equal(t, want, s.BadgerOptionsForTest().ValueLogFileSize)
}
