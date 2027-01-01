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

package badger

import (
	"runtime/debug"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// Badger holds up to six memtables of the configured size, so a default sized
// for bulk import throughput cannot fit under a small Go memory limit.
func TestProviderMemTableFollowsGoMemoryLimit(t *testing.T) {
	// Not t.Parallel: sets the process-wide Go memory limit.
	const limit = 256 << 20
	previous := debug.SetMemoryLimit(limit)
	t.Cleanup(func() { debug.SetMemoryLimit(previous) })
	coreSync := blob.ProviderDependencies{StorageMode: "core", RunMode: "sync"}

	bounded := map[string]any{
		"valueLogFileSize": testutil.TestBadgerValueLogFileSize,
	}

	store := resolveBadgerProvider(t, bounded, coreSync)
	require.EqualValues(t, limit/16, store.memTableSize)

	explicit := resolveBadgerProvider(t, map[string]any{
		"memTableSize":     64 << 20,
		"valueLogFileSize": testutil.TestBadgerValueLogFileSize,
	}, coreSync)
	require.EqualValues(t, 64<<20, explicit.memTableSize)

	// Only the bulk-import default is bounded.
	serve := resolveBadgerProvider(t, bounded, blob.ProviderDependencies{
		StorageMode: "core", RunMode: "serve",
	})
	require.EqualValues(t, DefaultMemTableSize, serve.memTableSize)
}
