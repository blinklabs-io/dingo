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

package keystore

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestKeyFileReadersRejectDirectory(t *testing.T) {
	t.Parallel()

	for _, read := range []func(string) ([]byte, error){
		ReadSecretKeyFile,
		ReadRegularKeyFile,
	} {
		_, err := read(t.TempDir())
		require.ErrorIs(t, err, ErrNotRegularFile)
	}
}

func TestReadRegularKeyFileRejectsOversizedEnvelope(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "opcert.cert")
	content := bytes.Repeat([]byte{' '}, maxKeyFileSize+1)
	require.NoError(t, os.WriteFile(path, content, 0o600))

	_, err := ReadRegularKeyFile(path)
	require.ErrorContains(t, err, "exceeds maximum size")
}
