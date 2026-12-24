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
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNamespaceReportsPublishedMarkerAfterSyncFailure(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	dir := filepath.Join(base, "active")
	moved := filepath.Join(base, "moved")
	namespace := "0123456789abcdef0123456789abcdef"
	require.NoError(t, WriteNamespace(dir, namespace))
	// The marker has been installed. If the directory moves out from under
	// a publisher before the directory sync, its failed confirmation must
	// still report that the marker was installed.
	require.NoError(t, os.Rename(dir, moved))
	err := syncPublishedNamespace(dir)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.True(t, NamespacePublished(err))
	got, readErr := ReadNamespace(moved)
	require.NoError(t, readErr)
	require.Equal(t, namespace, got)
}
