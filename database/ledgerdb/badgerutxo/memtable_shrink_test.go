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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

const (
	// minMemTableSize is the smallest non-zero memtable the node accepts.
	minMemTableSize = 6990507
	// writerMemTableSize is the memtable the crashed process wrote with,
	// Badger's default.
	writerMemTableSize = 64 << 20

	memTableCrashDirEnv   = "DINGO_TEST_MEMTABLE_CRASH_DIR"
	memTableCrashPhaseEnv = "DINGO_TEST_MEMTABLE_CRASH_PHASE"
	memTableCrashExitCode = 87

	phaseWrite  = "write"
	phaseReopen = "reopen"
	// phaseReopenUnlimited and phaseReopenLimited reopen without a size.
	phaseReopenUnlimited = "reopen-unlimited"
	phaseReopenLimited   = "reopen-limited"
)

// rowSet is a deterministic set of rows, written in batches of perBatch.
type rowSet struct {
	count, perBatch int
	key             func(i int) []byte
	value           func(i int) []byte
}

// inlineRows are large values below Badger's value threshold, so they live
// in the memtable and its write-ahead file.
var inlineRows = rowSet{
	count:    24,
	perBatch: 1,
	key:      func(i int) []byte { return fmt.Appendf(nil, "row-%03d", i) },
	value: func(i int) []byte {
		return bytes.Repeat([]byte{byte(i + 1)}, 900<<10)
	},
}

// smallRows have short keys and one-byte values, whose skiplist entries take
// more memtable arena than their write-ahead records take file.
var smallRows = rowSet{
	count:    120_000,
	perBatch: 10_000,
	key:      func(i int) []byte { return fmt.Appendf(nil, "small-row-%023d", i) },
	value:    func(i int) []byte { return []byte{byte(i%255 + 1)} },
}

func (r rowSet) write(t *testing.T, s *badgerutxo.Store) {
	t.Helper()
	bootstrap(t, s, point(1, 0x01))
	for b := 0; b*r.perBatch < r.count; b++ {
		slot := uint64(10 + b)
		rows := make([]badgerutxo.RowPut, 0, r.perBatch)
		for i := b * r.perBatch; i < min(r.count, (b+1)*r.perBatch); i++ {
			rows = append(rows, badgerutxo.RowPut{
				Key: r.key(i), Value: r.value(i), Slot: slot,
			})
		}
		tip := point(slot, byte(slot))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Rows: rows})
		require.NoError(t, err)
	}
}

// require checks every row of a set of at most 100 rows, and every 997th of
// a larger one.
func (r rowSet) require(t *testing.T, s *badgerutxo.Store) {
	t.Helper()
	step := 1
	if r.count > 100 {
		step = 997
	}
	for i := 0; i < r.count; i += step {
		got, ok, err := s.Row(r.key(i))
		require.NoError(t, err)
		require.True(t, ok, "row %d missing", i)
		require.True(t, bytes.Equal(r.value(i), got), "row %d changed", i)
	}
}

// crashChild runs in the process the parent test starts. The write phase
// leaves the rows in the memtable write-ahead files and exits without
// closing the store. The reopen phase opens the store at the smallest
// memtable: Badger ends the process when a replayed file does not fit the
// arena, which the parent sees as a failed exit.
func crashChild(t *testing.T, rows rowSet) bool {
	dir := os.Getenv(memTableCrashDirEnv)
	if dir == "" {
		return false
	}
	switch phase := os.Getenv(memTableCrashPhaseEnv); phase {
	case phaseWrite:
		s, err := badgerutxo.Open(
			dir, badgerutxo.WithMemTableSize(writerMemTableSize),
		)
		require.NoError(t, err)
		rows.write(t, s)
		os.Exit(memTableCrashExitCode)
	case phaseReopen:
		s, err := badgerutxo.Open(
			dir, badgerutxo.WithMemTableSize(minMemTableSize),
		)
		require.NoError(t, err)
		rows.require(t, s)
		require.Equal(
			t, int64(minMemTableSize), s.BadgerOptionsForTest().MemTableSize,
		)
		require.NoError(t, s.Close())
	default:
		t.Fatalf("unknown phase %q", phase)
	}
	return true
}

// runCrashChild runs test in a child process on dir for phase and returns
// its output and exit code.
func runCrashChild(t *testing.T, test, dir, phase string) (string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+test+"$")
	cmd.Env = append(
		os.Environ(),
		memTableCrashDirEnv+"="+dir,
		memTableCrashPhaseEnv+"="+phase,
	)
	out, err := cmd.CombinedOutput()
	if exited, ok := errors.AsType[*exec.ExitError](err); ok {
		return string(out), exited.ExitCode()
	}
	require.NoError(t, err, "%s", out)
	return string(out), 0
}

// memFiles returns the memtable write-ahead files in dir.
func memFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.mem"))
	require.NoError(t, err)
	return files
}

// crashThenReopen writes rows in a child that exits without closing the
// store, applies prepare to the files it left, and reopens the store at the
// smallest memtable in a second child.
func crashThenReopen(
	t *testing.T,
	test string,
	rows rowSet,
	prepare func(dir string),
) {
	t.Helper()
	dir := t.TempDir()
	out, code := runCrashChild(t, test, dir, phaseWrite)
	require.Equal(t, memTableCrashExitCode, code, "%s", out)
	require.NotEmpty(t, memFiles(t, dir))
	prepare(dir)

	out, code = runCrashChild(t, test, dir, phaseReopen)
	require.Zero(t, code, "%s", out)

	// The reopen flushed and deleted the write-ahead files.
	require.Empty(t, memFiles(t, dir))
	s := openAt(t, dir, minMemTableSize)
	rows.require(t, s)
	require.NoError(t, s.Close())
}

// openAt opens a store at memTable.
func openAt(t *testing.T, dir string, memTable int64) *badgerutxo.Store {
	t.Helper()
	s, err := badgerutxo.Open(dir, badgerutxo.WithMemTableSize(memTable))
	require.NoError(t, err)
	return s
}

// A store that a process exit left with committed values in its memtable
// write-ahead file opens at a smaller memtable than it was written with:
// Badger replays the file into an arena sized from the new setting, so the
// open first recovers the file at a size that holds it.
func TestOpenRecoversWALBeforeShrinkingMemTable(t *testing.T) {
	if crashChild(t, inlineRows) {
		return
	}
	t.Parallel()
	crashThenReopen(
		t, "TestOpenRecoversWALBeforeShrinkingMemTable", inlineRows,
		func(string) {},
	)
}

// Replaying a write-ahead file truncates it to the end of its records, so a
// process that exits after a replay and before the flush leaves a file no
// larger than its data. Short rows take more arena than file, so recovering
// such a file at its own size would not hold it.
func TestOpenRecoversTruncatedWALBeforeShrinkingMemTable(t *testing.T) {
	if crashChild(t, smallRows) {
		return
	}
	t.Parallel()
	crashThenReopen(
		t, "TestOpenRecoversTruncatedWALBeforeShrinkingMemTable", smallRows,
		func(dir string) {
			for _, f := range memFiles(t, dir) {
				data, err := os.ReadFile(f)
				require.NoError(t, err)
				end := len(bytes.TrimRight(data, "\x00"))
				require.Greater(t, end, minMemTableSize)
				require.NoError(t, os.Truncate(f, int64(end)))
			}
		},
	)
}

// A clean close flushes the memtable, so a store closed cleanly opens at a
// smaller memtable without any recovery.
func TestOpenShrinksMemTableAfterCleanClose(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := openAt(t, dir, writerMemTableSize)
	inlineRows.write(t, s)
	require.NoError(t, s.Close())
	require.Empty(t, memFiles(t, dir))

	small := openAt(t, dir, minMemTableSize)
	inlineRows.require(t, small)
	require.NoError(t, small.Close())
}

// largeInlineRows fill more than half of Badger's default memtable, so a
// recovery gated on the data alone would run at the default size.
var largeInlineRows = rowSet{
	count:    45,
	perBatch: 1,
	key:      inlineRows.key,
	value:    inlineRows.value,
}

// defaultCrashChild is crashChild for a store written at Badger's default
// memtable. The reopen phases open it without a size, with no Go memory
// limit or under one that shrinks the memtable, and report whether the open
// replayed the write-ahead files first.
func defaultCrashChild(t *testing.T) bool {
	dir := os.Getenv(memTableCrashDirEnv)
	if dir == "" {
		return false
	}
	debug.SetMemoryLimit(math.MaxInt64)
	phase := os.Getenv(memTableCrashPhaseEnv)
	if phase == phaseWrite {
		s, err := badgerutxo.Open(dir)
		require.NoError(t, err)
		largeInlineRows.write(t, s)
		os.Exit(memTableCrashExitCode)
	}
	wantRecovery := false
	switch phase {
	case phaseReopenUnlimited:
	case phaseReopenLimited:
		debug.SetMemoryLimit(256 << 20)
		wantRecovery = true
	default:
		t.Fatalf("unknown phase %q", phase)
	}
	var logs bytes.Buffer
	s, err := badgerutxo.Open(
		dir, badgerutxo.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	largeInlineRows.require(t, s)
	require.Equal(
		t, wantRecovery,
		strings.Contains(logs.String(), "replaying memtable write-ahead files"),
		"%s", logs.String(),
	)
	return true
}

// defaultCrashThenReopen writes largeInlineRows at the default memtable in a
// child that exits without closing the store and reopens it in phase.
func defaultCrashThenReopen(t *testing.T, test, phase string) {
	t.Helper()
	dir := t.TempDir()
	out, code := runCrashChild(t, test, dir, phaseWrite)
	require.Equal(t, memTableCrashExitCode, code, "%s", out)
	require.NotEmpty(t, memFiles(t, dir))
	out, code = runCrashChild(t, test, dir, phase)
	require.Zero(t, code, "%s", out)
}

// Without a Go memory limit or a configured size, the store opens at Badger's
// default memtable as it always has: Badger replays its own files.
func TestOpenSkipsRecoveryAtDefaultMemTable(t *testing.T) {
	if defaultCrashChild(t) {
		return
	}
	t.Parallel()
	defaultCrashThenReopen(
		t, "TestOpenSkipsRecoveryAtDefaultMemTable", phaseReopenUnlimited,
	)
}

// A Go memory limit that shrinks the default memtable below the files a
// crash left recovers them first, as a configured smaller size does.
func TestOpenRecoversWALWhenMemoryLimitShrinksMemTable(t *testing.T) {
	if defaultCrashChild(t) {
		return
	}
	t.Parallel()
	defaultCrashThenReopen(
		t, "TestOpenRecoversWALWhenMemoryLimitShrinksMemTable",
		phaseReopenLimited,
	)
}
