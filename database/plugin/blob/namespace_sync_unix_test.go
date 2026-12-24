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

package blob

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWriteNamespaceRequiresPublishedDirectorySync(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("POSIX directory mode cannot deny a privileged process read access")
	}
	dir := t.TempDir()
	// Publishing the marker needs directory write and search permission.
	// Opening the directory for fsync additionally needs read permission.
	require.NoError(t, os.Chmod(dir, 0o300))
	t.Cleanup(func() { require.NoError(t, os.Chmod(dir, 0o700)) })
	namespace := "0123456789abcdef0123456789abcdef"
	err := WriteNamespace(dir, namespace)
	require.ErrorIs(t, err, os.ErrPermission)
	require.True(t, NamespacePublished(err))
	got, readErr := ReadNamespace(dir)
	require.NoError(t, readErr)
	require.Equal(t, namespace, got)
}
