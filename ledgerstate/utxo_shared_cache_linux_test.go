//go:build linux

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

package ledgerstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// sharedTable writes a signed table one entry longer than a parse batch, so
// the last entry is decoded after the first callback has run.
func sharedTable(t *testing.T, mode os.FileMode) (string, []byte, string) {
	t.Helper()
	addr := append([]byte{0x60}, bytes.Repeat([]byte{0x11}, 28)...)
	value, err := cbor.Encode([]any{addr, uint64(1_000_000)})
	require.NoError(t, err)
	// A one-element array holding an indefinite-length map.
	table := []byte{0x81, 0xbf}
	for i := range utxoBatchSize + 1 {
		key, err := cbor.Encode(
			[]any{bytes.Repeat([]byte{0x22}, 32), uint32(i)},
		)
		require.NoError(t, err)
		table = append(append(table, key...), value...)
	}
	table = append(table, 0xff)
	path := filepath.Join(t.TempDir(), "tables")
	require.NoError(t, os.WriteFile(path, table, 0o600))
	require.NoError(t, os.Chmod(path, mode))
	sum := sha256.Sum256(table)
	return path, table, hex.EncodeToString(sum[:])
}

func TestParseUTxOsIgnoresWritesAfterDigestCheck(t *testing.T) {
	t.Parallel()
	path, table, digest := sharedTable(t, 0o660)
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	// Another user's handle, retained from before the import.
	writer, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	defer writer.Close()

	// The last entry's amount ends just before the break byte.
	amountAt := int64(len(table) - 2)
	var last uint64
	_, err = parseUTxOsFromOpenFileWithProgress(
		f, digest, t.TempDir(),
		func(batch []ParsedUTxO) error {
			last = batch[len(batch)-1].Amount
			_, err := writer.WriteAt([]byte{0x41}, amountAt)
			return err
		},
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(1_000_000), last,
		"an output written after the digest check reached the import")
}

// A table only this user can write is mapped in place: the scratch directory
// here does not exist, so any copy would fail.
func TestParseUTxOsMapsAPrivateTableInPlace(t *testing.T) {
	t.Parallel()
	path, _, digest := sharedTable(t, 0o640)
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	count, err := parseUTxOsFromOpenFileWithProgress(
		f, digest, filepath.Join(t.TempDir(), "absent"),
		func([]ParsedUTxO) error { return nil }, nil,
	)
	require.NoError(t, err)
	require.Equal(t, utxoBatchSize+1, count)
}
