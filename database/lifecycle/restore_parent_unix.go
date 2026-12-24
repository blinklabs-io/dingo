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

package lifecycle

import (
	"fmt"
	"io/fs"
	"os"
	"syscall"
)

func validateRestoreWorkParent(path string) error {
	_, err := inspectSnapshotPath(path, true)
	if err != nil {
		return fmt.Errorf("validate restore work parent %q: %w", path, err)
	}
	return nil
}

// restoreEntryOwnedByCurrentUser reports whether the entry belongs to the
// effective user. A shared work parent lets other users create entries with
// restore work-directory names; those are never this process's to open or
// delete.
func restoreEntryOwnedByCurrentUser(info fs.FileInfo) bool {
	uid, ok := restoreEntryOwner(info)
	return ok && int64(uid) == int64(os.Geteuid())
}

// requireTrustedRestoreDirOwner refuses a restore directory owned by neither
// the effective user nor root. Root already controls every path, so a
// root-owned directory grants no other user a hold over the restore.
func requireTrustedRestoreDirOwner(path string, info fs.FileInfo) error {
	uid, ok := restoreEntryOwner(info)
	if !ok {
		return fmt.Errorf("inspect owner of %q", path)
	}
	if int64(uid) != int64(os.Geteuid()) && uid != 0 {
		return fmt.Errorf("%q is owned by UID %d", path, uid)
	}
	return nil
}

// restoreEntryOwner returns the owner UID of a restore work entry. It is a
// variable because an unprivileged test cannot create a directory another
// user owns; tests replace it to present one.
var restoreEntryOwner = func(info fs.FileInfo) (uint32, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return stat.Uid, true
}
