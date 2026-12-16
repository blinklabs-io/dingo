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

//go:build unix

package badgerutxo_test

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// A child forked while Badger's directory descriptor is open holds a copy of
// that descriptor, and with it the flock, until its exec completes. These
// tests pin that a store directory can be reopened at once after Close, after
// an Open that failed, and after an Open that retried an empty memtable.

// holdDirLock starts a child that inherits a copy of the descriptor through
// which this process holds the flock on dir, so the child keeps the lock for
// about half a second after Badger closes its own descriptor. That is the
// state an exec leaves behind, made long enough that a reopen without the
// wait fails.
func holdDirLock(dir string) (*exec.Cmd, error) {
	var want unix.Stat_t
	if err := unix.Stat(dir, &want); err != nil {
		return nil, err
	}
	for fd := range 4096 {
		var st unix.Stat_t
		if unix.Fstat(fd, &st) != nil ||
			st.Mode&unix.S_IFMT != unix.S_IFDIR ||
			st.Dev != want.Dev || st.Ino != want.Ino {
			continue
		}
		// Close-on-exec, so no other child started meanwhile inherits it;
		// ExtraFiles clears the flag on the child's copy only.
		dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			return nil, err
		}
		f := os.NewFile(uintptr(dup), dir)
		defer f.Close()
		cmd := exec.Command("sleep", "0.5")
		cmd.ExtraFiles = []*os.File{f}
		return cmd, cmd.Start()
	}
	return nil, fmt.Errorf("no open descriptor on %s", dir)
}

func TestStoreCloseWaitsForInheritedDirLock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := badgerutxo.Open(dir)
	require.NoError(t, err)
	holder, err := holdDirLock(dir)
	require.NoError(t, err)
	defer func() { _ = holder.Wait() }()

	require.NoError(t, s.Close())
	s, err = badgerutxo.Open(dir)
	require.NoError(t, err, "reopen after Close")
	require.NoError(t, s.Close())
}

// TestFailedCloseWaitsForInheritedDirLock pins that a Close that reports an
// error still waits: Badger closes its lock descriptor on every path, so a
// close error does not mean the lock is still Badger's.
func TestFailedCloseWaitsForInheritedDirLock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := badgerutxo.Open(dir)
	require.NoError(t, err)
	holder, err := holdDirLock(dir)
	require.NoError(t, err)
	defer func() { _ = holder.Wait() }()

	// Badger removes its LOCK pid file and then closes the lock descriptor
	// even when the removal failed, so a missing file makes Close report an
	// error with Badger's descriptor already closed.
	require.NoError(t, os.Remove(filepath.Join(dir, "LOCK")))

	require.ErrorContains(t, s.Close(), "DB.Close")
	s, err = badgerutxo.Open(dir)
	require.NoError(t, err, "reopen after a failed Close")
	require.NoError(t, s.Close())
}

func TestFailedOpenWaitsForInheritedDirLock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := open(t, dir)
	bootstrap(t, s, point(1, 0x01), out(0xAA, 0))
	require.NoError(t, s.Close())

	// The indexer runs while Open holds the lock, and its oversized row then
	// fails Open after the database is open.
	var (
		once    sync.Once
		holder  *exec.Cmd
		holdErr error
	)
	oversized := func([]byte) [][]byte {
		once.Do(func() { holder, holdErr = holdDirLock(dir) })
		return [][]byte{make([]byte, 64<<10)}
	}
	_, err := badgerutxo.Open(dir, badgerutxo.WithIndexer(oversized))
	require.NoError(t, holdErr)
	require.NotNil(t, holder, "the indexer never ran")
	defer func() { _ = holder.Wait() }()
	require.ErrorContains(t, err, "badgerutxo: index outputs: Key with size")

	s, err = badgerutxo.Open(dir)
	require.NoError(t, err, "reopen after a failed Open")
	require.NoError(t, s.Close())
}

// TestEmptyMemtableRetryWaitsForInheritedDirLock covers the retry inside Open,
// which the other tests cannot reach: the first attempt fails and releases its
// directory lock while a child process still holds an inherited descriptor
// carrying a flock on the directory. Once the first attempt has released the
// lock, the test locks the directory and hands the only copy of that
// descriptor to a child, which keeps the lock until the test ends it. The
// child is ended only when Open's wait finds the lock held a second time, so
// the retry meets the held lock on every run, and an Open that retried without
// waiting, or gave up after one probe, fails.
func TestEmptyMemtableRetryWaitsForInheritedDirLock(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(
		t,
		os.WriteFile(filepath.Join(dir, "00099.mem"), nil, 0o600),
	)

	var (
		holder  *exec.Cmd
		stdin   io.WriteCloser
		holdErr error
		started bool
		busy    int
	)
	// The child exits at end of input, closing the last copy of the locked
	// descriptor; Wait returns only once that has happened.
	release := func() {
		if holder == nil {
			return
		}
		_ = stdin.Close()
		_ = holder.Wait()
		holder = nil
	}
	defer release()
	hold := func() {
		f, err := os.Open(dir)
		if err != nil {
			holdErr = err
			return
		}
		defer f.Close()
		// Blocking: another test's fork may briefly hold a copy of the first
		// attempt's descriptor.
		if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
			holdErr = err
			return
		}
		cmd := exec.Command("cat")
		cmd.ExtraFiles = []*os.File{f}
		w, err := cmd.StdinPipe()
		if err != nil {
			holdErr = err
			return
		}
		if err := cmd.Start(); err != nil {
			holdErr = err
			return
		}
		holder, stdin, started = cmd, w, true
	}
	onBusy := func() {
		busy++
		if busy == 2 {
			release()
		}
	}

	s, err := badgerutxo.Open(
		dir,
		badgerutxo.WithRetryNotifyForTest(hold, onBusy),
	)
	require.NoError(t, holdErr)
	require.True(
		t,
		started,
		"the first attempt did not fail on the empty memtable",
	)
	require.NoError(t, err, "open with an empty memtable")
	require.NoError(t, s.Close())
	require.GreaterOrEqual(t, busy, 2, "Open did not probe the held lock again")
}
