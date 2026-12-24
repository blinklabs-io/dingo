//go:build linux || darwin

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
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/stretchr/testify/require"
)

func TestSnapshotAbortsWhenDirectoryCannotBeSynced(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("POSIX directory modes cannot deny a privileged process read access")
	}
	for _, name := range []string{"snapshot", "parent", "outer", "base"} {
		t.Run(name, func(t *testing.T) {
			src := newLedgerInternalSnapshotSource(t)
			base := snapshotTestParent(t)
			outer := filepath.Join(base, "outer")
			parent := filepath.Join(outer, "parent")
			dir := filepath.Join(parent, "snapshot")
			failurePath := map[string]string{
				"snapshot": dir, "parent": parent, "outer": outer, "base": base,
			}[name]
			store := src.db.Blob()
			src.db.SetBlobStore(snapshotBlobBackuper{
				BlobStore: store,
				backup: func(ctx context.Context, dst io.Writer) error {
					if err := store.(blob.Backuper).Backup(ctx, dst); err != nil {
						return err
					}
					// Keep path traversal and cleanup possible, but
					// deny the read access needed to open for fsync.
					return os.Chmod(failurePath, 0o300)
				},
			})
			t.Cleanup(func() {
				src.db.SetBlobStore(store)
				if err := os.Chmod(failurePath, 0o700); !os.IsNotExist(err) {
					require.NoError(t, err)
				}
			})
			_, err := src.snapshot(t.Context(), dir)
			require.ErrorIs(t, err, os.ErrPermission)
			require.ErrorContains(t, err, "sync snapshot directory")
			require.ErrorContains(t, err, failurePath)
			require.True(t, manifestMissing(dir))
			if err := os.Chmod(failurePath, 0o700); !os.IsNotExist(err) {
				require.NoError(t, err)
			}
			entries, err := ListSnapshotsContext(t.Context(), base)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}
