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

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// shortTempDir returns a temporary directory with a path short enough to
// leave room for a fallback socket directory inside it, unlike t.TempDir,
// which embeds the test name. A long TMPDIR is passed over for /tmp, and the
// test is skipped when neither is short enough.
func shortTempDir(t *testing.T) string {
	t.Helper()
	for _, root := range []string{os.TempDir(), "/tmp"} {
		dir, err := os.MkdirTemp(root, "dd")
		if err != nil {
			continue
		}
		if devnetSocketDirFits(
			filepath.Join(dir, "dingo-devnet-000000000000"),
		) {
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			return dir
		}
		_ = os.RemoveAll(dir)
	}
	t.Skip("no temporary directory is short enough for a socket path")
	return ""
}

func TestDevnetSocketPathFallsBackWhenRunDirectoryIsTooLong(t *testing.T) {
	t.Parallel()

	tempDir := shortTempDir(t)
	runDir := filepath.Join(tempDir, strings.Repeat("d", 120))
	got, err := devnetSocketPathIn(runDir, tempDir)
	require.NoError(t, err)
	require.NotContains(t, got, runDir)
	require.Equal(t, "dingo.socket", filepath.Base(got))
	require.LessOrEqual(t, len(got), devnetSocketLimit())
	require.Equal(t, tempDir, filepath.Dir(filepath.Dir(got)))

	again, err := devnetSocketPathIn(runDir, tempDir)
	require.NoError(t, err)
	require.Equal(t, got, again, "the fallback is stable for one run directory")
	other, err := devnetSocketPathIn(runDir+"x", tempDir)
	require.NoError(t, err)
	require.NotEqual(t, got, other)
}

func TestDevnetSocketPathSkipsAMissingTemporaryDirectory(t *testing.T) {
	t.Parallel()

	tempDir := shortTempDir(t)
	missing := filepath.Join(tempDir, "missing")
	runDir := filepath.Join(tempDir, strings.Repeat("d", 120))
	got, err := devnetSocketPathIn(runDir, missing, tempDir)
	require.NoError(t, err)
	require.Equal(t, tempDir, filepath.Dir(filepath.Dir(got)))
}

func TestDevnetSocketPathReportsWhenNothingFits(t *testing.T) {
	t.Parallel()

	long := filepath.Join(shortTempDir(t), strings.Repeat("t", 120))
	_, err := devnetSocketPathIn(
		filepath.Join(long, strings.Repeat("d", 120)),
		long,
	)
	require.ErrorContains(t, err, "platform limit")
}

func TestDevnetSocketPathLeavesRoomForListenerStaging(t *testing.T) {
	t.Parallel()

	limit := devnetSocketLimit()
	// The published path fits, but the listener's staging path would not.
	runDir := "/" + strings.Repeat("d", limit-len("/dingo.socket")-1)
	require.LessOrEqual(t, len(filepath.Join(runDir, "dingo.socket")), limit)
	got, err := devnetSocketPathIn(runDir, shortTempDir(t))
	require.NoError(t, err)
	require.NotContains(t, got, runDir)
}

func TestDevnetFaucetIsOnlyOnTheDevnetCommand(t *testing.T) {
	t.Parallel()

	flag := devnetCommand().Flags().Lookup("faucet-address")
	require.NotNil(t, flag)
	require.Equal(t, "127.0.0.1:3010", flag.DefValue)
	require.Nil(t, serveCommand().Flags().Lookup("faucet-address"))
	require.Nil(t, loadCommand().Flags().Lookup("faucet-address"))
	require.Nil(t, syncCommand().Flags().Lookup("faucet-address"))
}

func TestDevnetPipePathIsAValidPipeNamePerRunDirectory(t *testing.T) {
	t.Parallel()
	runDir := filepath.Join(shortTempDir(t), "state")
	got := devnetPipePath(runDir)
	require.True(t, strings.HasPrefix(got, `\\.\pipe\`), got)
	name := strings.TrimPrefix(got, `\\.\pipe\`)
	require.NotEmpty(t, name)
	require.NotContains(t, name, `\`)
	require.NotContains(t, name, "/")
	require.NotContains(t, name, ":")
	require.Equal(t, got, devnetPipePath(runDir))
	require.NotEqual(t, got, devnetPipePath(runDir+"x"))
}

func TestEnsureDevnetSocketDirLeavesPipesAlone(t *testing.T) {
	// Not t.Parallel: t.Chdir changes the process working directory.
	cwd := t.TempDir()
	t.Chdir(cwd)
	runDir := filepath.Join(cwd, "run")
	pipe := devnetPipePath(runDir)

	remove, err := ensureDevnetSocketDir(pipe, runDir)
	require.NoError(t, err)
	require.NoError(t, remove())
	entries, err := os.ReadDir(cwd)
	require.NoError(t, err)
	require.Empty(t, entries, "a pipe name must not create directories")
}
