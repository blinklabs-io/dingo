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

package fsyncdir

import (
	"errors"
	"testing"

	"golang.org/x/sys/windows"
)

func TestSyncStrictRefusesBestEffortOpen(t *testing.T) {
	// Not t.Parallel: this swaps the process-wide Windows directory opener.
	original := openDirectoryForSync
	t.Cleanup(func() { openDirectoryForSync = original })
	openDirectoryForSync = func(*uint16) (windows.Handle, error) {
		return windows.InvalidHandle, windows.ERROR_ACCESS_DENIED
	}
	if err := Sync("signing-state"); err != nil {
		t.Fatalf("legacy best-effort behavior changed: %v", err)
	}
	if err := SyncStrict("signing-state"); !errors.Is(
		err,
		windows.ERROR_ACCESS_DENIED,
	) {
		t.Fatalf("strict sync accepted an unconfirmed open: %v", err)
	}
}
