//go:build !windows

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

package dirlock

import (
	"errors"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

const releasePoll = 2 * time.Millisecond

// WaitRelease blocks until the flock Badger held on dir is free, or
// timeout passes. It reports false only on timeout; a directory it cannot open
// holds no lock to wait for.
//
// Badger releases that lock only by closing its directory descriptor, and a
// child process forked while the descriptor was open holds a copy that keeps
// the lock until the child's exec completes. Any goroutine starting a process
// during DB.Close can therefore leave the directory locked for a short time
// after Close returns, so an immediate in-process reopen fails with "Cannot
// acquire directory lock". The probe unlocks explicitly before closing, which
// releases the lock even if its own descriptor is inherited by another fork.
// The wait is bounded because a lock still held after an exec's worth of time
// is most likely another process's, which no wait here can release; the next
// open then reports it.
func WaitRelease(dir string, timeout time.Duration) bool {
	return WaitReleaseNotify(dir, timeout, nil)
}

// WaitReleaseNotify is WaitRelease that calls onBusy, when non-nil, each time
// the probe finds the lock held and before it waits to probe again. An
// interrupted probe says nothing about the lock, so it is retried without
// calling onBusy.
func WaitReleaseNotify(
	dir string,
	timeout time.Duration,
	onBusy func(),
) bool {
	f, err := os.Open(dir)
	if err != nil {
		return true
	}
	defer f.Close()
	fd := int(f.Fd()) //nolint:gosec // descriptor values fit in int
	deadline := time.Now().Add(timeout)
	for {
		err := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			_ = unix.Flock(fd, unix.LOCK_UN)
			return true
		}
		held := lockHeld(err)
		if !held && !errors.Is(err, unix.EINTR) {
			return true
		}
		if held && onBusy != nil {
			onBusy()
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(releasePoll)
	}
}

// lockHeld reports whether a failed non-blocking flock proves that another
// descriptor holds the lock.
func lockHeld(err error) bool {
	return errors.Is(err, unix.EWOULDBLOCK)
}
