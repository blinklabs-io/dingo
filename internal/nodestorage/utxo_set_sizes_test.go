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

package nodestorage_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/stretchr/testify/require"
)

func TestOpenUtxoSetAppliesTheMemTableSize(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	set, _, err := nodestorage.OpenUtxoSet(nodestorage.UtxoSetConfig{
		DataDir:           dataDir,
		CardanoNodeConfig: &cardano.CardanoNodeConfig{},
		MemTableSize:      12 << 20,
		BlockCacheSize:    5 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	files, err := filepath.Glob(filepath.Join(utxoset.DirFor(dataDir), "*.mem"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	info, err := os.Stat(files[0])
	require.NoError(t, err)
	// Badger maps a memtable file of twice the memtable size.
	require.Equal(t, int64(2*12<<20), info.Size())
}
