//go:build dingo_extra_plugins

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

package mysql

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	name := filepath.Base(os.Args[0])
	if name == "mysqldump" || name == "mysqldump.exe" {
		if err := writeFixtureMySQLDump(os.Args[1:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

func writeFixtureMySQLDump(args []string) error {
	if record := os.Getenv("DINGO_MYSQL_FIXTURE_ARGS"); record != "" {
		if err := os.WriteFile(record, []byte(strings.Join(args, "\n")), 0o600); err != nil {
			return err
		}
	}
	if len(args) == 0 || !strings.HasPrefix(args[len(args)-1], "--result-file=") {
		return fmt.Errorf("missing result file in %v", args)
	}
	staged := strings.TrimPrefix(args[len(args)-1], "--result-file=")
	if dst := os.Getenv("DINGO_MYSQL_FIXTURE_CONCURRENT_DEST"); dst != "" {
		if err := os.WriteFile(staged, []byte("partial"), 0o600); err != nil {
			return err
		}
		if err := os.WriteFile(dst, []byte("concurrent"), 0o600); err != nil {
			return err
		}
		return errors.New("simulated mysqldump failure")
	}
	return os.WriteFile(staged, []byte("dump"), 0o600)
}

// TestConnArgsParsesDSN validates that a mysql DSN is correctly decomposed
// into the --host/--port/--user CLI flags mysqldump/mysql expect and a
// MYSQL_PWD environment entry for the password, with the resolved
// database name also returned.
func TestConnArgsParsesDSN(t *testing.T) {
	env, args, database, err := connArgs(
		"alice:s3cret@tcp(db.internal:3307)/mydb",
	)
	require.NoError(t, err)
	require.Equal(t, "mydb", database)
	require.Contains(t, args, "--host=db.internal")
	require.Contains(t, args, "--port=3307")
	require.Contains(t, args, "--user=alice")
	require.True(
		t,
		slices.ContainsFunc(
			env,
			func(kv string) bool { return kv == "MYSQL_PWD=s3cret" },
		),
	)
}

// TestConnArgsOmitsPasswordWhenAbsent validates that no MYSQL_PWD entry is
// emitted at all when the DSN carries no password, rather than an empty
// value that could still be treated as "authenticate with an empty
// password" by the client tools.
//
// connArgs extends the real process environment (see
// TestConnArgsInheritsParentEnvironment), so this only proves anything if
// the test runner itself doesn't already have MYSQL_PWD set -- clear it
// first and restore whatever was there afterward, rather than trusting
// the ambient environment to be clean (CI/integration setups for this
// exact backend commonly export it).
func TestConnArgsOmitsPasswordWhenAbsent(t *testing.T) {
	t.Setenv("MYSQL_PWD", "")
	require.NoError(t, os.Unsetenv("MYSQL_PWD"))
	env, _, _, err := connArgs("alice@tcp(db.internal:3306)/mydb")
	require.NoError(t, err)
	for _, kv := range env {
		require.NotContains(t, kv, "MYSQL_PWD=")
	}
}

// TestConnArgsStripsStaleAmbientPasswordWhenDSNHasNone guards a real gap:
// connArgs used to build its subprocess environment from a plain
// os.Environ(), only ever appending its own MYSQL_PWD when the DSN had a
// password -- so a MYSQL_PWD already set in this process's own
// environment (an operator's shell/systemd unit using that variable for
// something else, or a leftover from a previous deployment) silently
// survived into a DSN that specifies no password at all, authenticating
// mysqldump/mysql with different credentials than the DSN itself
// specifies rather than the empty password the app's own connection pool
// actually uses.
func TestConnArgsStripsStaleAmbientPasswordWhenDSNHasNone(t *testing.T) {
	t.Setenv("MYSQL_PWD", "stale-ambient-password")
	env, _, _, err := connArgs("alice@tcp(db.internal:3306)/mydb")
	require.NoError(t, err)
	for _, kv := range env {
		require.NotContains(t, kv, "MYSQL_PWD=")
	}
}

// TestConnArgsRejectsNonTCPNetwork validates that a unix-socket DSN is
// rejected up front with a clear error, since backup/restore's --host/
// --port CLI flags only make sense for a TCP connection.
func TestConnArgsRejectsNonTCPNetwork(t *testing.T) {
	_, _, _, err := connArgs("alice@unix(/tmp/mysql.sock)/mydb")
	require.Error(t, err)
}

// TestConnArgsAcceptsAddressFamilyRestrictedTCP guards a real gap:
// connArgs used to reject tcp4/tcp6 outright even though
// mysqldriver.Config.Net (and the metadata store's own connection pool)
// accepts them same as plain tcp -- there is no equivalent
// mysqldump/mysql CLI flag to force IPv4-only or IPv6-only dialing, but
// that's a reason to fall back to plain --host/--port resolution, not to
// refuse the DSN outright.
func TestConnArgsAcceptsAddressFamilyRestrictedTCP(t *testing.T) {
	for _, network := range []string{"tcp4", "tcp6"} {
		t.Run(network, func(t *testing.T) {
			_, args, _, err := connArgs(
				"alice@" + network + "(db.internal:3306)/mydb",
			)
			require.NoError(t, err)
			require.Contains(t, args, "--host=db.internal")
		})
	}
}

// TestConnArgsInheritsParentEnvironment validates that connArgs extends
// the process's real environment (so PATH etc. survive and mysqldump/
// mysql can actually be found) instead of replacing it with just the
// MYSQL_PWD variable it adds.
func TestConnArgsInheritsParentEnvironment(t *testing.T) {
	t.Setenv("DINGO_TEST_MARKER_VAR", "present")
	env, _, _, err := connArgs("alice@tcp(db.internal:3306)/mydb")
	require.NoError(t, err)
	require.True(
		t,
		slices.ContainsFunc(env, func(kv string) bool {
			return kv == "DINGO_TEST_MARKER_VAR=present"
		}),
		"connArgs must inherit the parent process environment (PATH, etc.), "+
			"not replace it -- otherwise mysqldump/mysql can't even be found",
	)
}

// TestConnArgsMapsSSLMode guards a real gap: connArgs used to drop the
// DSN's TLS setting entirely, so mysqldump/mysql always connected in
// plaintext (or failed outright against a server enforcing TLS) no matter
// what the app's own connection pool was configured with. It then guarded
// a second real gap found by actually running the Docker image's shipped
// client: that client is MariaDB's (mariadb-client-10.11), which rejects
// "--ssl-mode" entirely ("unknown variable"), so the mapping must produce
// MariaDB's older --ssl/--skip-ssl/--ssl-verify-server-cert flags instead
// -- "true" (verify CA and hostname) in particular must not collapse to a
// weaker, unverified mode.
func TestConnArgsMapsSSLMode(t *testing.T) {
	tests := []struct {
		tlsConfig string
		wantArgs  []string
		wantErr   bool
	}{
		{"", []string{"--skip-ssl"}, false},
		{"false", []string{"--skip-ssl"}, false},
		{"true", []string{"--ssl", "--ssl-verify-server-cert"}, false},
		{"skip-verify", nil, true},
		{"preferred", []string{"--ssl"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.tlsConfig, func(t *testing.T) {
			dsn := "alice@tcp(db.internal:3306)/mydb"
			if tt.tlsConfig != "" {
				dsn += "?tls=" + tt.tlsConfig
			}
			_, args, _, err := connArgs(dsn)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			for _, want := range tt.wantArgs {
				require.Contains(t, args, want)
			}
		})
	}
}

// TestConnArgsRejectsCustomNamedTLSConfig validates that a custom
// registered TLS config name (via mysql.RegisterTLSConfig, referencing an
// arbitrary *tls.Config the driver resolves internally) is rejected with
// a clear error rather than guessing an --ssl-mode that could silently
// under- or over-verify relative to what that custom config actually does.
func TestConnArgsRejectsCustomNamedTLSConfig(t *testing.T) {
	_, _, _, err := connArgs(
		"alice@tcp(db.internal:3306)/mydb?tls=my-custom-config",
	)
	require.Error(t, err)
}

// TestBackupMySQLFailureDoesNotTouchDestination mirrors sqlite's
// TestBackupFailureDoesNotTouchDestination: a failed mysqldump must not
// leave a partial or clobbered file at dstPath, even if something else
// creates a file there concurrently.
func TestBackupMySQLFailureDoesNotTouchDestination(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "backup.sql")
	testutil.InstallTestExecutable(t, "mysqldump")
	t.Setenv("DINGO_MYSQL_FIXTURE_CONCURRENT_DEST", dst)
	err := backupMySQL(
		context.Background(),
		"alice@tcp(db.internal:3306)/mydb",
		dst,
	)
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.ErrorContains(t, err, "simulated mysqldump failure")
	data, err := os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, []byte("concurrent"), data)
}

// TestBackupMySQLRejectsExistingDestination validates that BackupTo
// refuses to run mysqldump at all when dstPath already exists, rather
// than overwriting or racing whatever created it.
func TestBackupMySQLRejectsExistingDestination(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "backup.sql")
	require.NoError(t, os.WriteFile(dst, []byte("existing"), 0o600))
	testutil.InstallTestExecutable(t, "mysqldump")
	record := filepath.Join(t.TempDir(), "args")
	t.Setenv("DINGO_MYSQL_FIXTURE_ARGS", record)
	err := backupMySQL(
		context.Background(),
		"alice@tcp(db.internal:3306)/mydb",
		dst,
	)
	require.ErrorContains(t, err, "already exists")
	require.NoFileExists(t, record)
}

// Omitting CREATE DATABASE/USE lets restore target another database.
func TestBackupMySQLDumpArguments(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "backup.sql")
	testutil.InstallTestExecutable(t, "mysqldump")
	record := filepath.Join(t.TempDir(), "args")
	t.Setenv("DINGO_MYSQL_FIXTURE_ARGS", record)
	require.NoError(t, backupMySQL(
		context.Background(),
		"alice@tcp(db.internal:3306)/mydb",
		dst,
	))
	recorded, err := os.ReadFile(record)
	require.NoError(t, err)
	gotArgs := strings.Split(string(recorded), "\n")
	require.GreaterOrEqual(t, len(gotArgs), 2)
	require.Contains(t, gotArgs, "--single-transaction")
	require.NotContains(t, gotArgs, "--databases")
	require.Equal(t, "mydb", gotArgs[len(gotArgs)-2])
	require.True(t, strings.HasPrefix(gotArgs[len(gotArgs)-1], "--result-file="))
}

// A dump that carried the lock secret would give every database restored from
// it the same lock name, computable by anyone holding the dump.
func TestBackupMySQLDumpSkipsMigrationLockTable(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "backup.sql")
	testutil.InstallTestExecutable(t, "mysqldump")
	record := filepath.Join(t.TempDir(), "args")
	t.Setenv("DINGO_MYSQL_FIXTURE_ARGS", record)
	require.NoError(t, backupMySQL(
		context.Background(),
		"alice@tcp(db.internal:3306)/mydb",
		dst,
	))
	recorded, err := os.ReadFile(record)
	require.NoError(t, err)
	require.Contains(
		t,
		strings.Split(string(recorded), "\n"),
		"--ignore-table=mydb."+migrations.LockTableName,
	)
}

// TestBackupMySQLRequiresConfiguredDatabase validates that BackupTo
// errors cleanly when the DSN names no database, instead of running
// mysqldump with no target and producing a confusing tool-level failure.
func TestBackupMySQLRequiresConfiguredDatabase(t *testing.T) {
	err := backupMySQL(
		context.Background(),
		"alice@tcp(db.internal:3306)/",
		filepath.Join(t.TempDir(), "backup.sql"),
	)
	require.Error(t, err)
}

// TestValidateMySQLBackupRejectsMissingFile validates that
// validateMySQLBackup reports a missing backup file as an error.
func TestValidateMySQLBackupRejectsMissingFile(t *testing.T) {
	err := validateMySQLBackup(
		context.Background(),
		filepath.Join(t.TempDir(), "missing.sql"),
	)
	require.Error(t, err)
}

// TestValidateMySQLBackupRejectsEmptyFile guards a real gap existence
// alone doesn't catch: a zero-byte backup file (e.g. mysqldump crashing
// before writing anything, or PublishBackupFile publishing an empty
// staged file) passes a plain os.Stat existence check but is obviously
// not a usable backup.
func TestValidateMySQLBackupRejectsEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.sql")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	err := validateMySQLBackup(context.Background(), path)
	require.Error(t, err)
}

// TestValidateMySQLBackupAcceptsNonEmptyFile validates the success path.
func TestValidateMySQLBackupAcceptsNonEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backup.sql")
	require.NoError(
		t, os.WriteFile(path, []byte("-- MySQL dump\n"), 0o600),
	)
	require.NoError(t, validateMySQLBackup(context.Background(), path))
}
