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
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// TestDirectoryLockIsFreeDuringConcurrentExec pins that a store directory can
// be reopened at once after Close, after an Open that failed, and after an
// Open that retried an empty memtable, while other goroutines start child
// processes. A child forked while Badger's directory descriptor is open holds
// a copy of that descriptor, and with it the flock, until its exec completes.
func TestDirectoryLockIsFreeDuringConcurrentExec(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("Windows children do not inherit the parent's lock handle")
	}
	require.NotEmpty(t, os.Args)

	stop := make(chan struct{})
	var spawners sync.WaitGroup
	for range 1 {
		spawners.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				// -test.run=^$ makes the child exit without running tests.
				_ = exec.Command(os.Args[0], "-test.run=^$").Run()
			}
		})
	}
	defer func() {
		close(stop)
		spawners.Wait()
	}()

	const reopens = 10
	t.Run("after Close", func(t *testing.T) {
		dir := t.TempDir()
		for i := range reopens {
			s, err := badgerutxo.Open(dir)
			require.NoError(t, err, "reopen %d after Close", i)
			require.NoError(t, s.Close())
		}
	})
	t.Run("after a failed Open", func(t *testing.T) {
		dir := t.TempDir()
		s := open(t, dir)
		bootstrap(t, s, point(1, 0x01), out(0xAA, 0))
		require.NoError(t, s.Close())
		oversized := func([]byte) [][]byte {
			return [][]byte{make([]byte, 64<<10)}
		}
		for i := range reopens {
			_, err := badgerutxo.Open(
				dir, badgerutxo.WithIndexer(oversized),
			)
			require.ErrorContains(
				t, err, "badgerutxo: index outputs: Key with size",
			)
			s, err := badgerutxo.Open(dir)
			require.NoError(t, err, "reopen %d after a failed Open", i)
			require.NoError(t, s.Close())
		}
	})
	t.Run("after an empty memtable", func(t *testing.T) {
		dir := t.TempDir()
		for i := range reopens {
			empty := filepath.Join(dir, "00099.mem")
			require.NoError(t, os.WriteFile(empty, nil, 0o600))
			s, err := badgerutxo.Open(dir)
			require.NoError(t, err, "open %d with an empty memtable", i)
			require.NoError(t, s.Close())
		}
	})
}
