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
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// minMemTableSize is the smallest non-zero memtable the node accepts.
const minMemTableSize = 6990507

// writeInlineRows commits count rows of size bytes each, below Badger's value
// threshold so the values live in the memtable and its write-ahead file.
func writeInlineRows(
	t *testing.T,
	s *badgerutxo.Store,
	count, size int,
) map[string][]byte {
	t.Helper()
	bootstrap(t, s, point(1, 0x01))
	want := make(map[string][]byte, count)
	for i := range count {
		slot := uint64(10 + i)
		key := fmt.Appendf(nil, "row-%03d", i)
		value := bytes.Repeat([]byte{byte(i + 1)}, size)
		tip := point(slot, byte(slot))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
			Rows: []badgerutxo.RowPut{{Key: key, Value: value, Slot: slot}},
		})
		require.NoError(t, err)
		want[string(key)] = value
	}
	return want
}

// copyDir copies the files of src into a new directory, as a crash leaves
// them: whatever the memtable write-ahead files held when the copy was taken.
func copyDir(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	require.NoError(t, err)
	for _, e := range entries {
		if e.IsDir() || e.Name() == "LOCK" {
			continue
		}
		in, err := os.Open(filepath.Join(src, e.Name()))
		require.NoError(t, err)
		out, err := os.Create(filepath.Join(dst, e.Name()))
		require.NoError(t, err)
		_, err = io.Copy(out, in)
		require.NoError(t, err)
		require.NoError(t, in.Close())
		require.NoError(t, out.Close())
	}
	return dst
}

// openAt opens a store at memTable. An arena too small for a replayed
// memtable ends the process in Badger, so the failure is that line.
func openAt(t *testing.T, dir string, memTable int64) *badgerutxo.Store {
	t.Helper()
	s, err := badgerutxo.Open(dir, badgerutxo.WithMemTableSize(memTable))
	require.NoError(t, err)
	return s
}

func requireRows(t *testing.T, s *badgerutxo.Store, want map[string][]byte) {
	t.Helper()
	for k, v := range want {
		got, ok, err := s.Row([]byte(k))
		require.NoError(t, err)
		require.True(t, ok, "row %s missing", k)
		require.True(t, bytes.Equal(v, got), "row %s changed", k)
	}
}

// A store that an unclean shutdown left with committed values still in its
// memtable write-ahead file opens at a smaller memtable than it was written
// with: Badger replays the file into an arena sized from the new setting, so
// the open first recovers the file at a size that holds it.
func TestOpenRecoversWALBeforeShrinkingMemTable(t *testing.T) {
	t.Parallel()
	live := t.TempDir()
	s, err := badgerutxo.Open(live, badgerutxo.WithMemTableSize(64<<20))
	require.NoError(t, err)
	want := writeInlineRows(t, s, 24, 900<<10)
	crashed := copyDir(t, live)
	require.NoError(t, s.Close())

	small := openAt(t, crashed, minMemTableSize)
	requireRows(t, small, want)
	require.Equal(
		t, int64(minMemTableSize), small.BadgerOptionsForTest().MemTableSize,
	)
	require.NoError(t, small.Close())

	// The recovery flushed and deleted the write-ahead file.
	left, err := filepath.Glob(filepath.Join(crashed, "*.mem"))
	require.NoError(t, err)
	require.Empty(t, left)
	again := openAt(t, crashed, minMemTableSize)
	requireRows(t, again, want)
	require.NoError(t, again.Close())
}

// A clean close flushes the memtable, so a store closed cleanly opens at a
// smaller memtable without any recovery.
func TestOpenShrinksMemTableAfterCleanClose(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := badgerutxo.Open(dir, badgerutxo.WithMemTableSize(64<<20))
	require.NoError(t, err)
	want := writeInlineRows(t, s, 24, 900<<10)
	require.NoError(t, s.Close())

	small := openAt(t, dir, minMemTableSize)
	requireRows(t, small, want)
	require.NoError(t, small.Close())
}
