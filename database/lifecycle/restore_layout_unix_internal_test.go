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
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

func TestRestoreValidatedRejectsUnwritableParentBeforeWork(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("root can write to any directory")
	}
	parent := t.TempDir()
	require.NoError(t, os.Chmod(parent, 0o500))
	t.Cleanup(func() { _ = os.Chmod(parent, 0o700) })

	_, err := RestoreValidated(
		context.Background(),
		newRestoreInternalTestHost(t),
		nil,
		t.TempDir(),
		filepath.Join(parent, "db"),
		nil,
		RestoreStorageConfig{Blob: testutil.BadgerBlobConfig()},
	)
	require.ErrorContains(t, err, "cannot write to")
	require.ErrorContains(t, err, parent)
}

func TestMountInfoHasMountPoint(t *testing.T) {
	t.Parallel()

	table := "36 25 0:32 / /data rw - ext4 /dev/vda rw\n" +
		"37 36 0:33 / /data/db rw - ext4 /dev/vda rw\n" +
		"38 36 0:34 / /data/my\\040db rw - ext4 /dev/vda rw\n"
	require.True(t, mountInfoHasMountPoint(table, "/data/db"))
	require.True(t, mountInfoHasMountPoint(table, "/data/my db"))
	require.False(t, mountInfoHasMountPoint(table, "/data/other"))
}
