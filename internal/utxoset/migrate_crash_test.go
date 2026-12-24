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

package utxoset_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/gouroboros/cbor"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/stretchr/testify/require"
)

const (
	migrationCrashDirEnv   = "DINGO_TEST_UTXO_MIGRATION_CRASH_DIR"
	migrationCrashExitCode = 87
	migrationVerifiedLog   = "verified the live UTxO set against the metadata store"
)

type exitOnMigrationVerification struct{ slog.Handler }

func (h exitOnMigrationVerification) Handle(ctx context.Context, r slog.Record) error {
	if err := h.Handler.Handle(ctx, r); err != nil {
		return err
	}
	if r.Message == migrationVerifiedLog {
		os.Exit(migrationCrashExitCode)
	}
	return nil
}

func (h exitOnMigrationVerification) WithAttrs(attrs []slog.Attr) slog.Handler {
	return exitOnMigrationVerification{Handler: h.Handler.WithAttrs(attrs)}
}

func (h exitOnMigrationVerification) WithGroup(name string) slog.Handler {
	return exitOnMigrationVerification{Handler: h.Handler.WithGroup(name)}
}

func TestMigrateFromSQLResumesAfterProcessExitBeforeSync(t *testing.T) {
	if dir := os.Getenv(migrationCrashDirEnv); dir != "" {
		db, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: dir})
		require.NoError(t, err)
		set := openMigrationSet(t, utxoset.DirFor(dir))
		t.Cleanup(func() { _ = set.Close() })
		// The synchronous log runs before the explicit Badger sync.
		// Exiting here bypasses normal close and flush.
		logger := slog.New(exitOnMigrationVerification{
			Handler: slog.NewTextHandler(os.Stdout, nil),
		})
		require.NoError(t, nodestorage.MigrateUtxoRows(t.Context(), db, set, dir, logger))
		t.Fatal("migration did not reach the verification log")
	}

	t.Parallel()
	const outputs = 25
	dir := t.TempDir()
	tip := slotPoint(50)
	require.True(t, t.Run("seed released database", func(t *testing.T) {
		db, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: dir})
		require.NoError(t, err)
		require.NoError(t, db.SetTip(ochainsync.Tip{Point: tip}, nil))
		for id := range byte(outputs) {
			storeMigrationCrashOutput(t, db, id+1)
		}
	}))

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(
		ctx,
		os.Args[0],
		"-test.run=^TestMigrateFromSQLResumesAfterProcessExitBeforeSync$",
	)
	cmd.Env = append(
		os.Environ(), "TMPDIR="+dir, "TMP="+dir, "TEMP="+dir, migrationCrashDirEnv+"="+dir,
	)
	output, err := cmd.CombinedOutput()
	var exited *exec.ExitError
	require.ErrorAs(t, err, &exited, "%s", output)
	require.Equal(t, migrationCrashExitCode, exited.ExitCode(), "%s", output)
	require.Contains(t, string(output), migrationVerifiedLog)

	db, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: dir})
	require.NoError(t, err)
	progress, err := db.GetSyncState(utxoset.MigrationSyncKey, nil)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("bootstrapped:%d:%x", tip.Slot, tip.Hash), progress)
	marked, err := db.GetSyncState(database.UtxoSetMigratedSyncKey, nil)
	require.NoError(t, err)
	require.Empty(t, marked)
	requireMigrationCrashRows(t, db, outputs)

	// The metadata store is still authoritative. A new output at the same
	// tip must be loaded on retry even if Badger retained the earlier copy.
	newOutput := storeMigrationCrashOutput(t, db, outputs+1)
	set := openMigrationSet(t, utxoset.DirFor(dir))
	t.Cleanup(func() { _ = set.Close() })
	require.NoError(t, nodestorage.MigrateUtxoRows(t.Context(), db, set, dir, nil))

	count, err := set.Count()
	require.NoError(t, err)
	require.EqualValues(t, outputs+1, count)
	got, ok, err := set.Get(bytes.Repeat([]byte{outputs + 1}, 32), 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, newOutput, got)
	actualTip, ok, err := set.Tip()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, tip, actualTip)
	progress, err = db.GetSyncState(utxoset.MigrationSyncKey, nil)
	require.NoError(t, err)
	require.Empty(t, progress)
	marked, err = db.GetSyncState(database.UtxoSetMigratedSyncKey, nil)
	require.NoError(t, err)
	require.Equal(t, "1", marked)
	requireMigrationCrashRows(t, db, outputs+1)
}

func storeMigrationCrashOutput(t *testing.T, db *database.Database, id byte) []byte {
	t.Helper()
	address := append([]byte{0x60}, bytes.Repeat([]byte{id}, 28)...)
	encoded, err := cbor.Encode([]any{address, uint64(id)})
	require.NoError(t, err)
	row := models.Utxo{
		TxId: bytes.Repeat([]byte{id}, 32), AddedSlot: 50,
		Address: address, PaymentKey: address[1:], Amount: types.Uint64(id),
	}
	require.NoError(t, db.Transaction(t.Context(), true).Do(func(txn *database.Txn) error {
		if err := db.CreateUtxo(t.Context(), txn, &row); err != nil {
			return err
		}
		return db.Blob().SetUtxo(txn.Blob(), row.TxId, row.OutputIdx, encoded)
	}))
	return encoded
}

func requireMigrationCrashRows(t *testing.T, db *database.Database, want int) {
	t.Helper()
	count := 0
	require.NoError(t, db.IterateLiveUtxos(t.Context(), nil, func(*models.Utxo) error {
		count++
		return nil
	}))
	require.Equal(t, want, count)
}
