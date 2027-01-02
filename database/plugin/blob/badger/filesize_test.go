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
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/database/internal/badgermem"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewRejectsFileSizesBadgerCannotMap(t *testing.T) {
	t.Parallel()
	tooLarge := badgermem.MaxFileSize(strconv.IntSize) + 1
	for name, opt := range map[string]BlobStoreBadgerOptionFunc{
		"valueLogFileSize": WithValueLogFileSize(tooLarge),
		"memTableSize":     WithMemTableSize(tooLarge),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := New(WithDataDir(t.TempDir()), WithDeferOpen(), opt)
			require.ErrorContains(t, err, name)
		})
	}
}

// A 64-bit default store reserves 2 GiB on disk on Windows, and only a 32-bit
// build can fail to map one, so this runs on 32-bit platforms alone.
func TestDefaultStoreOpensOn32Bit(t *testing.T) {
	t.Parallel()
	if strconv.IntSize == 64 {
		t.Skip("requires a 32-bit build")
	}
	for _, runMode := range []string{"serve", "sync"} {
		t.Run(runMode, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			host := plugin.NewHost()
			require.NoError(t, RegisterProvider(host))
			t.Cleanup(func() {
				require.NoError(t, host.Stop(context.Background()))
			})
			_, err := plugin.Resolve[*BlobStoreBadger](
				context.Background(), host,
				plugin.CapabilityStorageBlob, "badger", nil,
				blob.ProviderDependencies{
					DataDir: dir, StorageMode: "core", RunMode: runMode,
				},
			)
			require.NoError(t, err)
			info, err := os.Stat(filepath.Join(dir, "blob", "000001.vlog"))
			require.NoError(t, err)
			assert.Equal(t, int64(128<<20), info.Size())
		})
	}
}
