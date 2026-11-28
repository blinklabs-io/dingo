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

package sqlstore

import (
	"bytes"
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// An output names its datum by row id. When a rollback abandons the block
// that revealed the datum, an output of an earlier block still names the row,
// so it reverts to an unrevealed row instead of being deleted, and the output
// keeps reporting its datum hash.
func TestRollbackKeepsTheDatumRowAnOutputNames(t *testing.T) {
	t.Parallel()
	c := newExpiringChain(t)
	raw := []byte{0x82, 0x01, 0x05}
	hash := lcommon.Blake2b256Hash(raw)

	c.apply(100, expiryTestTx(t, 0x11, nil, datumHashOutput(t, raw)))
	c.apply(200, expiryTestTx(t, 0x22, witnessDatum(raw)), raw)
	revealed, err := c.store.GetDatum(hash, nil)
	require.NoError(t, err)
	require.NotNil(t, revealed)
	require.EqualValues(t, 200, revealed.AddedSlot)

	require.NoError(t, c.store.DeleteTransactionsAfterSlot(150, nil))

	got, err := c.store.GetUtxo(bytes.Repeat([]byte{0x11}, 32), 0, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, hash.Bytes(), got.DatumHash,
		"the output still names its datum")
	var rows, empty int
	require.NoError(t, c.store.writeDB.QueryRow(
		`SELECT COUNT(*), COALESCE(SUM(LENGTH(raw_datum) = 0), 0)
FROM datum WHERE hash = ?`, hash.Bytes(),
	).Scan(&rows, &empty))
	require.Equal(t, 1, rows, "the row the output names is kept")
	require.Equal(t, 1, empty, "and is unrevealed")
	unrevealed, err := c.store.GetDatum(hash, nil)
	require.NoError(t, err)
	require.Nil(t, unrevealed, "readers see no revealed datum")
}
