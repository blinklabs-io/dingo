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
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && int64(stat.Uid) == int64(os.Geteuid())
}

// requireTrustedRestoreDirOwner refuses a restore directory owned by neither
// the effective user nor root.
func requireTrustedRestoreDirOwner(path string, info fs.FileInfo) error {
	return requireTrustedSnapshotOwner(path, info)
}
