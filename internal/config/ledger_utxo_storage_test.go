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

package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestLedgerUtxoStorageSizesDefaultToBadgerDefaults(t *testing.T) {
	t.Parallel()
	cfg := validTestConfig()
	require.Zero(t, cfg.LedgerUtxoBlockCacheSize)
	require.Zero(t, cfg.LedgerUtxoMemTableSize)
	require.NoError(t, cfg.validate(cfg.RunMode, minUnprivilegedPort))
}

// Not t.Parallel: LoadConfig replaces the process-wide global config.
func TestLedgerUtxoStorageSizesFromYAML(t *testing.T) {
	resetGlobalConfig()
	t.Cleanup(resetGlobalConfig)
	path := filepath.Join(t.TempDir(), "dingo.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
ledgerUtxoBlockCacheSize: 33554432
ledgerUtxoMemTableSize: 16777216
`), 0o600))
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	require.Equal(t, int64(33554432), cfg.LedgerUtxoBlockCacheSize)
	require.Equal(t, int64(16777216), cfg.LedgerUtxoMemTableSize)
}

// Not t.Parallel: t.Setenv and the process-wide global config.
func TestLedgerUtxoStorageSizesEnvAndFlagOverride(t *testing.T) {
	resetGlobalConfig()
	t.Cleanup(resetGlobalConfig)
	t.Setenv("HOME", t.TempDir())
	unsetEnv(t, "CARDANO_DINGO_LEDGER_UTXO_BLOCK_CACHE_SIZE")
	unsetEnv(t, "CARDANO_DINGO_LEDGER_UTXO_MEM_TABLE_SIZE")
	t.Setenv("DINGO_LEDGER_UTXO_BLOCK_CACHE_SIZE", "1048576")
	t.Setenv("DINGO_LEDGER_UTXO_MEM_TABLE_SIZE", "8388608")
	path := filepath.Join(t.TempDir(), "dingo.yaml")
	require.NoError(t, os.WriteFile(path, []byte(""), 0o600))
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	require.Equal(t, int64(1048576), cfg.LedgerUtxoBlockCacheSize)
	require.Equal(t, int64(8388608), cfg.LedgerUtxoMemTableSize)

	cmd := &cobra.Command{Use: "dingo"}
	RegisterFlags(cmd)
	require.NoError(t, cmd.ParseFlags([]string{
		"--ledger-utxo-block-cache-size=2097152",
		"--ledger-utxo-mem-table-size=10485760",
	}))
	require.NoError(t, ApplyFlags(cmd, cfg))
	require.Equal(t, int64(2097152), cfg.LedgerUtxoBlockCacheSize)
	require.Equal(t, int64(10485760), cfg.LedgerUtxoMemTableSize)
}

func TestLedgerUtxoStorageSizesValidate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		cache     int64
		memTable  int64
		wantError string
	}{
		{name: "unset"},
		{name: "set", cache: 1 << 20, memTable: 8 << 20},
		{name: "memtable at the minimum", memTable: 6990507},
		{
			name: "negative block cache", cache: -1,
			wantError: "ledgerUtxoBlockCacheSize must not be negative",
		},
		{
			name: "negative memtable", memTable: -1,
			wantError: "ledgerUtxoMemTableSize must not be negative",
		},
		{
			name: "memtable below the minimum", memTable: 6990506,
			wantError: "ledgerUtxoMemTableSize must be zero or at least",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := validTestConfig()
			cfg.LedgerUtxoBlockCacheSize = tc.cache
			cfg.LedgerUtxoMemTableSize = tc.memTable
			err := cfg.validate(cfg.RunMode, minUnprivilegedPort)
			if tc.wantError == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}
