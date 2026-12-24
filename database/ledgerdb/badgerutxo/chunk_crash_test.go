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
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

const (
	crashBatchEnv      = "DINGO_TEST_BADGER_CRASH_BATCH"
	crashBatchExitCode = 86
	crashBeforeWrite   = "writeRequests called. Writing to value log"
)

func chunkBadgerOptions(dir string, memtable int64) badger.Options {
	return badger.DefaultOptions(dir).WithLogger(nil).
		WithMemTableSize(memtable).WithValueThreshold(1024).
		WithValueLogFileSize(1 << 20).WithBlockCacheSize(8 << 20).
		WithNumVersionsToKeep(16)
}

type crashBatchFixture struct {
	Dir      string
	Memtable int64
	Commits  int
	Tip      *ocommon.Point
	Batch    badgerutxo.LedgerBatch
	// RollbackTo, when set, applies Batch to completion and then crashes the
	// rollback to this point at its Commits'th Badger write.
	RollbackTo *ocommon.Point
}

// crashBadgerWriter stops before the first write that should not commit.
// Badger's sole writer logs this synchronously before writing the value log.
type crashBadgerWriter struct {
	remaining atomic.Int64
}

func (*crashBadgerWriter) Errorf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
}

func (*crashBadgerWriter) Warningf(string, ...any) {}
func (*crashBadgerWriter) Infof(string, ...any)    {}

func (l *crashBadgerWriter) Debugf(format string, _ ...any) {
	if format == crashBeforeWrite && l.remaining.Load() > 0 && l.remaining.Add(-1) == 0 {
		fmt.Fprintln(os.Stderr, format)
		os.Exit(crashBatchExitCode)
	}
}

func TestBadgerChunkCrashProcess(t *testing.T) {
	path := os.Getenv(crashBatchEnv)
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var fixture crashBatchFixture
	require.NoError(t, json.Unmarshal(data, &fixture))
	logger := &crashBadgerWriter{}
	s, err := badgerutxo.OpenWithBadgerOptionsForTest(
		chunkBadgerOptions(fixture.Dir, fixture.Memtable).
			WithSyncWrites(true).
			WithLogger(logger),
	)
	require.NoError(t, err)
	defer s.Close()

	// Each preceding synchronous request has synced its value log and
	// memtable WAL before the caller can submit the next request.
	if fixture.RollbackTo == nil {
		logger.remaining.Store(int64(fixture.Commits + 1))
	}
	_, err = s.ApplyLedgerBatch(fixture.Tip, fixture.Batch)
	require.NoError(t, err)
	if fixture.RollbackTo == nil {
		t.Fatal("batch returned before reaching the targeted Badger write")
	}
	logger.remaining.Store(int64(fixture.Commits + 1))
	_, err = s.Rollback(*fixture.RollbackTo)
	require.NoError(t, err)
	t.Fatal("rollback returned before reaching the targeted Badger write")
}

func crashChunkBatch(
	t *testing.T, dir string, memtable int64, commits int,
	tip *ocommon.Point, batch badgerutxo.LedgerBatch,
) {
	t.Helper()
	runCrashFixture(t, crashBatchFixture{
		Dir: dir, Memtable: memtable, Commits: commits, Tip: tip, Batch: batch,
	})
}

// crashChunkRollback applies batch in full, then crashes the rollback to
// target at its commits'th Badger write.
func crashChunkRollback(
	t *testing.T, dir string, memtable int64, commits int,
	tip *ocommon.Point, batch badgerutxo.LedgerBatch, target ocommon.Point,
) {
	t.Helper()
	runCrashFixture(t, crashBatchFixture{
		Dir: dir, Memtable: memtable, Commits: commits, Tip: tip, Batch: batch,
		RollbackTo: &target,
	})
}

func runCrashFixture(t *testing.T, fixture crashBatchFixture) {
	t.Helper()
	data, err := json.Marshal(fixture)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "batch.json")
	require.NoError(t, os.WriteFile(path, data, 0o600))

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBadgerChunkCrashProcess$")
	cmd.Env = append(os.Environ(), crashBatchEnv+"="+path)
	out, err := cmd.CombinedOutput()
	var exited *exec.ExitError
	require.ErrorAs(t, err, &exited, "%s", out)
	require.Equal(t, crashBatchExitCode, exited.ExitCode(), "%s", out)
	require.Contains(t, string(out), crashBeforeWrite)
}

func requireBatchCommittedLast(
	t *testing.T, s *badgerutxo.Store, before, failSlot uint64, nonceCount int,
) {
	t.Helper()
	tips, marks, nonces, err := s.BatchVersionsSinceForTest(before)
	require.NoError(t, err)
	require.Len(t, tips, 1, "only the final transaction writes the tip")
	final := tips[0].Version
	require.Greater(t, final, before+2, "there are at least two intermediate commits")
	require.Len(t, marks, 2, "one intermediate mark and its final deletion")
	require.True(t, marks[0].Deleted)
	require.Equal(t, final, marks[0].Version)
	require.False(t, marks[1].Deleted)
	require.Equal(t, before+1, marks[1].Version)
	require.Len(t, marks[1].Value, 8)
	require.Equal(t, failSlot, binary.BigEndian.Uint64(marks[1].Value))
	require.Len(t, nonces, nonceCount)
	for _, nonce := range nonces {
		require.False(t, nonce.Deleted)
		require.Equal(t, final, nonce.Version)
	}
}
