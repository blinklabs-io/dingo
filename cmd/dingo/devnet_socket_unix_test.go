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

//go:build unix

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestEnsureDevnetSocketDirIsPrivate(t *testing.T) {
	t.Parallel()

	runDir := filepath.Join(t.TempDir(), "state")
	socketPath := filepath.Join(t.TempDir(), "sock", "dingo.socket")
	dir := filepath.Dir(socketPath)

	remove, err := ensureDevnetSocketDir(socketPath, runDir)
	require.NoError(t, err)
	info, err := os.Lstat(dir)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
	// An existing private directory is reused.
	_, err = ensureDevnetSocketDir(socketPath, runDir)
	require.NoError(t, err)
	require.NoError(t, remove())
	require.NoFileExists(t, dir)
}

func TestEnsureDevnetSocketDirRejectsUnsafeEntries(t *testing.T) {
	t.Parallel()

	runDir := filepath.Join(t.TempDir(), "state")
	base := t.TempDir()

	open := filepath.Join(base, "open")
	require.NoError(t, os.Mkdir(open, 0o755))
	require.NoError(t, os.Chmod(open, 0o755))
	_, err := ensureDevnetSocketDir(filepath.Join(open, "dingo.socket"), runDir)
	require.ErrorContains(t, err, "private directory")

	target := filepath.Join(base, "target")
	require.NoError(t, os.Mkdir(target, 0o700))
	link := filepath.Join(base, "link")
	require.NoError(t, os.Symlink(target, link))
	_, err = ensureDevnetSocketDir(filepath.Join(link, "dingo.socket"), runDir)
	require.ErrorContains(t, err, "private directory")

	// A socket inside the run directory needs no extra directory.
	remove, err := ensureDevnetSocketDir(
		filepath.Join(runDir, "dingo.socket"),
		runDir,
	)
	require.NoError(t, err)
	require.NoError(t, remove())
}

func TestEnsureDevnetSocketDirRejectsAFile(t *testing.T) {
	t.Parallel()

	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0o700))
	require.NoError(t, os.Chmod(file, 0o700))
	_, err := ensureDevnetSocketDir(
		filepath.Join(file, "dingo.socket"),
		filepath.Join(t.TempDir(), "state"),
	)
	require.ErrorContains(t, err, "private directory")
}

// On Windows the socket is a named pipe, so these hold only for Unix.
func TestDevnetSocketPathStaysInRunDirectory(t *testing.T) {
	t.Parallel()

	runDir := filepath.Join(shortTempDir(t), "state")
	got, err := devnetSocketPath(runDir)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(runDir, "dingo.socket"), got)
}

func TestDevnetConfigPlacesSocketInRunDirectory(t *testing.T) {
	t.Parallel()

	for name, runDir := range map[string]string{
		"short": filepath.Join(shortTempDir(t), "state"),
		"long":  filepath.Join(shortTempDir(t), strings.Repeat("d", 120)),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, prepareDevnetStateAtPath(
				runDir, true, false, time.Now(),
			))
			data, err := os.ReadFile(filepath.Join(runDir, "dingo.yaml"))
			require.NoError(t, err)
			var config struct {
				SocketPath string `yaml:"socketPath"`
			}
			require.NoError(t, yaml.Unmarshal(data, &config))
			want, err := devnetSocketPath(runDir)
			require.NoError(t, err)
			require.True(t, filepath.IsAbs(config.SocketPath))
			if name == "short" {
				require.Equal(
					t,
					filepath.Join(runDir, "dingo.socket"),
					config.SocketPath,
				)
			} else {
				require.NotContains(t, config.SocketPath, runDir)
			}
			require.Equal(t, want, config.SocketPath)
			require.LessOrEqual(t, len(config.SocketPath), devnetSocketLimit())
		})
	}
}
