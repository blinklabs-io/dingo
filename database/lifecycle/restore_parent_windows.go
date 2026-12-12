//go:build windows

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
	"os"
)

func validateRestoreWorkParent(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("inspect restore work parent %q: %w", path, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("restore work parent %q is not a real directory", path)
	}
	return nil
}

// restoreEntryOwnedByCurrentUser always reports true: Windows ownership is
// ACL based and the work parent is private to the user's profile.
func restoreEntryOwnedByCurrentUser(os.FileInfo) bool {
	return true
}

func requireTrustedRestoreDirOwner(string, os.FileInfo) error {
	return nil
}
