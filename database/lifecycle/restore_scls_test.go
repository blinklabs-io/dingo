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

package lifecycle_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/lifecycle"
	"github.com/stretchr/testify/require"
)

func TestRestoreRefusesAnSCLSSnapshot(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "snap")
	require.NoError(t, os.Mkdir(dir, 0o700))
	// A keyed restore reads the manifest first; an unkeyed local one inspects
	// the native payload files before it does.
	opt := lifecycle.WithManifestKey(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, lifecycle.WriteManifest(dir, lifecycle.Manifest{
		Format:     lifecycle.SnapshotFormatSCLS,
		SCLSBytes:  1,
		SCLSSHA256: "00",
	}, opt))
	_, err := lifecycle.RestoreValidated(
		t.Context(), nil, nil, dir,
		filepath.Join(t.TempDir(), "target"), nil,
		lifecycle.RestoreStorageConfig{}, opt,
	)
	require.ErrorIs(t, err, lifecycle.ErrSnapshotNotRestorable)
}

func TestUnkeyedRestoreRefusesAnSCLSSnapshotAsNotRestorable(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "snap")
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, os.Chmod(dir, 0o700))
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, lifecycle.SCLSFileName), []byte("x"), 0o600,
	))
	require.NoError(t, lifecycle.WriteManifest(dir, lifecycle.Manifest{
		Format:     lifecycle.SnapshotFormatSCLS,
		SCLSBytes:  1,
		SCLSSHA256: "00",
	}))
	_, err := lifecycle.RestoreValidated(
		t.Context(), nil, nil, dir,
		filepath.Join(t.TempDir(), "target"), nil,
		lifecycle.RestoreStorageConfig{},
	)
	require.ErrorIs(t, err, lifecycle.ErrSnapshotNotRestorable)
}

func TestUnkeyedRestoreRefusesAnUntrustedSCLSSnapshotAsNotRestorable(
	t *testing.T,
) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "snap")
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, lifecycle.SCLSFileName), []byte("x"), 0o666,
	))
	require.NoError(t, os.Chmod(dir, 0o777))
	require.NoError(t, os.Chmod(
		filepath.Join(dir, lifecycle.SCLSFileName), 0o666,
	))
	require.NoError(t, lifecycle.WriteManifest(dir, lifecycle.Manifest{
		Format:     lifecycle.SnapshotFormatSCLS,
		SCLSBytes:  1,
		SCLSSHA256: "00",
	}))
	_, err := lifecycle.RestoreValidated(
		t.Context(), nil, nil, dir,
		filepath.Join(t.TempDir(), "target"), nil,
		lifecycle.RestoreStorageConfig{},
	)
	require.ErrorIs(t, err, lifecycle.ErrSnapshotNotRestorable)
	require.NotErrorIs(t, err, lifecycle.ErrSnapshotTrustRequired)
}
