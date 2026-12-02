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

package badgerutxo

import (
	"bytes"
	"encoding/binary"
	"testing"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func txIndexTestValue(slot uint64, blockHash []byte) []byte {
	value := make([]byte, TxIndexValueHeaderLen, TxIndexValueHeaderLen+hashLen)
	binary.BigEndian.PutUint64(value, slot)
	return append(value, blockHash...)
}

func TestBootstrapImportClearsTxIndexBackfillState(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	hash := bytes.Repeat([]byte{0x11}, hashLen)
	blockHash := bytes.Repeat([]byte{0x22}, hashLen)
	key := TxIndexKey(hash)
	value := txIndexTestValue(20, blockHash)
	require.NoError(t, s.MergeTxIndexBackfill(
		[]TxIndexBackfillRow{{Key: key, Value: value}},
		TxIndexBackfillProgress{
			Cursor: 2,
			Floor:  10,
			Lineage: &TxIndexBackfillLineage{
				Index: 1,
				Slot:  20,
				Hash:  blockHash,
			},
		},
	))

	require.NoError(t, s.BootstrapImport(
		ocommon.Point{Slot: 30, Hash: bytes.Repeat([]byte{0x33}, hashLen)},
		func(func(Output) error) error { return nil },
	))

	_, ok, err := s.Row(key)
	require.NoError(t, err)
	require.False(t, ok)
	loaded, err := s.TxIndexLoaded()
	require.NoError(t, err)
	require.True(t, loaded)
	progress, err := s.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, progress)
	var owned bool
	require.NoError(t, s.view(func(txn *badger.Txn) error {
		_, owned, err = getRow(txn, txIndexBackfillOwnedKey(hash, value))
		return err
	}))
	require.False(t, owned)
}

func TestResetTxIndexBackfillRechecksOwnershipBeforeDelete(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	hash := bytes.Repeat([]byte{0x11}, hashLen)
	blockHash := bytes.Repeat([]byte{0x22}, hashLen)
	key := TxIndexKey(hash)
	backfilled := txIndexTestValue(20, blockHash)
	require.NoError(t, s.MergeTxIndexBackfill(
		[]TxIndexBackfillRow{{Key: key, Value: backfilled}},
		TxIndexBackfillProgress{
			Cursor: 2,
			Floor:  10,
			Lineage: &TxIndexBackfillLineage{
				Index: 1,
				Slot:  20,
				Hash:  blockHash,
			},
		},
	))

	s.afterTxIndexBackfillOwnedScan = func() {
		s.afterTxIndexBackfillOwnedScan = nil
		require.NoError(t, s.update(func(txn *badger.Txn) error {
			if err := txn.Delete(txIndexBackfillOwnedKey(hash, backfilled)); err != nil {
				return err
			}
			return txn.Set(key, []byte("live"))
		}))
	}
	require.NoError(t, s.ResetTxIndexBackfill())

	value, ok, err := s.Row(key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte("live"), value)
	progress, err := s.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, progress)
}
