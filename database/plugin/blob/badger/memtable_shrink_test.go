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

package badger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	badgerdb "github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

const (
	shrinkDirEnv   = "DINGO_TEST_BLOB_SHRINK_DIR"
	shrinkPhaseEnv = "DINGO_TEST_BLOB_SHRINK_PHASE"
	shrinkExitCode = 87
	shrinkRows     = 24
)

// shrinkChild runs in the process the parent test starts. The write phase
// leaves 21 MiB in the memtable write-ahead file and exits without closing
// the store; the reopen phase opens it with an 8 MiB memtable.
func shrinkChild(t *testing.T) bool {
	dir := os.Getenv(shrinkDirEnv)
	if dir == "" {
		return false
	}
	memTable := int64(64 << 20)
	if os.Getenv(shrinkPhaseEnv) == "reopen" {
		memTable = 8 << 20
	}
	store, err := New(
		WithDataDir(dir),
		WithMemTableSize(memTable),
		WithValueLogFileSize(testutil.TestBadgerValueLogFileSize),
		WithGc(false),
	)
	require.NoError(t, err)
	for i := range shrinkRows {
		key := fmt.Appendf(nil, "row-%03d", i)
		want := bytes.Repeat([]byte{byte(i + 1)}, 900<<10)
		if os.Getenv(shrinkPhaseEnv) == "write" {
			require.NoError(t, store.DB().Update(func(txn *badgerdb.Txn) error {
				return txn.Set(key, want)
			}))
			continue
		}
		require.NoError(t, store.DB().View(func(txn *badgerdb.Txn) error {
			item, err := txn.Get(key)
			if err != nil {
				return err
			}
			got, err := item.ValueCopy(nil)
			require.True(t, bytes.Equal(want, got), "row %d changed", i)
			return err
		}))
	}
	if os.Getenv(shrinkPhaseEnv) == "write" {
		os.Exit(shrinkExitCode)
	}
	require.NoError(t, store.Close())
	return true
}

// A store killed with a memtable larger than the one it reopens with (a
// bulk import, or a restart under a smaller Go memory limit) must still open.
func TestOpenRecoversWALBeforeShrinkingMemTable(t *testing.T) {
	if shrinkChild(t) {
		return
	}
	t.Parallel()
	dir := t.TempDir()
	run := func(phase string) (string, int) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(
			ctx, os.Args[0],
			"-test.run=^TestOpenRecoversWALBeforeShrinkingMemTable$",
		)
		cmd.Env = append(
			os.Environ(), shrinkDirEnv+"="+dir, shrinkPhaseEnv+"="+phase,
		)
		out, err := cmd.CombinedOutput()
		if exited, ok := errors.AsType[*exec.ExitError](err); ok {
			return string(out), exited.ExitCode()
		}
		require.NoError(t, err, "%s", out)
		return string(out), 0
	}
	out, code := run("write")
	require.Equal(t, shrinkExitCode, code, "%s", out)
	out, code = run("reopen")
	require.Zero(t, code, "%s", out)
}
