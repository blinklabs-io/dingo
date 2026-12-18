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
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func delegatedPoolStakeReads(t *testing.T, db *sql.DB, query string, args []any) int {
	t.Helper()
	roots := map[int64]string{}
	rows, err := db.Query(`SELECT rootpage,tbl_name FROM sqlite_schema WHERE tbl_name IN ('utxo','utxo_spend','utxo_pointer','reward_live_stake') AND rootpage>0`)
	require.NoError(t, err)
	for rows.Next() {
		var root int64
		var name string
		require.NoError(t, rows.Scan(&root, &name))
		roots[root] = name
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	rows, err = db.Query("EXPLAIN "+query, args...)
	require.NoError(t, err)
	count := 0
	for rows.Next() {
		var addr, p1, p2, p3, p5 int64
		var opcode string
		var p4, comment sql.NullString
		require.NoError(t, rows.Scan(&addr, &opcode, &p1, &p2, &p3, &p4, &p5, &comment))
		if (opcode == "OpenRead" || opcode == "ReopenIdx") && p3 == 0 && roots[p2] != "" {
			count++
		}
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	return count
}

func TestDelegatedPoolEnumerationSkipsStakeTables(t *testing.T) {
	t.Parallel()
	for _, era := range []uint{5, 6, 7} {
		t.Run(fmt.Sprint(era), func(t *testing.T) {
			t.Parallel()
			store, recorder := newRecordingSQLiteStore(t)
			for epoch := range uint64(5) {
				require.NoError(t, store.SetEpoch(epoch*1000, epoch, nil, nil, nil, nil, era, 1, 1000, nil))
			}
			zero := depositHeldPoolKey(0x51)
			funded := depositHeldPoolKey(0x52)
			unregistered := depositHeldPoolKey(0x53)
			reaped := depositHeldPoolKey(0x54)
			inactive := depositHeldPoolKey(0x55)
			future := depositHeldPoolKey(0x56)
			for i, account := range []*models.Account{
				{Pool: zero.Bytes(), Active: true, CreatedSlot: 10, AddedSlot: 10},
				{Pool: funded.Bytes(), Active: true, CreatedSlot: 10, AddedSlot: 10},
				{Pool: funded.Bytes(), Active: true, CreatedSlot: 10, AddedSlot: 10},
				{Pool: unregistered.Bytes(), Active: true, CreatedSlot: 10, AddedSlot: 10},
				{Pool: reaped.Bytes(), Active: true, CreatedSlot: 10, AddedSlot: 10},
				{Pool: inactive.Bytes(), Active: false, CreatedSlot: 10, AddedSlot: 10},
				{Pool: nil, Active: true, CreatedSlot: 10, AddedSlot: 10},
				{Pool: []byte{}, Active: true, CreatedSlot: 10, AddedSlot: 10},
				{Pool: future.Bytes(), Active: true, CreatedSlot: 1700, AddedSlot: 1700},
			} {
				account.StakingKey = bytes.Repeat([]byte{byte(i + 1)}, 28)
				require.NoError(t, store.ImportAccount(account, nil))
			}
			require.NoError(t, store.ImportUtxos([]models.Utxo{{TxId: bytes.Repeat([]byte{0x61}, 32), OutputIdx: 0, AddedSlot: 20, Amount: types.Uint64(123), StakingKey: bytes.Repeat([]byte{2}, 28)}}, nil))
			writeDepositHeldCert(t, store, 100, 0, depositHeldRegistration(reaped), 0)
			writeDepositHeldCert(t, store, 1200, 0, depositHeldRetirement(reaped, 2), 0)
			require.NoError(t, store.ClearDelegationsToRetiredPool(reaped.Bytes(), 2000, nil))
			for _, slots := range [][2]uint64{{1500, 0}, {1500, 1499}, {1500, 2000}, {2500, 3000}} {
				snapshot, boundary := slots[0], slots[1]
				mark := len(recorder.executions())
				got, err := store.GetEpochBoundaryDelegatedPoolKeyHashes(snapshot, boundary, nil)
				require.NoError(t, err)
				var actual recordedExecution
				for _, execution := range recorder.executions()[mark:] {
					if strings.Contains(execution.query, "SELECT DISTINCT pool_key_hash FROM active_") {
						actual = execution
						break
					}
				}
				require.NotEmpty(t, actual.query)
				normalizedBoundary := boundary
				if boundary <= snapshot {
					normalizedBoundary = 0
				}
				legacy, args, err := store.historicalStakeCTE(t.Context(), store.writeDB, snapshot, normalizedBoundary, nil, 0, 0, "active_delegation.pool_key_hash IS NOT NULL", nil)
				require.NoError(t, err)
				legacy += "\nSELECT DISTINCT pool_key_hash FROM active_delegator_stake"
				rows, err := store.writeDB.Query(legacy, args...)
				require.NoError(t, err)
				var old [][]byte
				for rows.Next() {
					var hash []byte
					require.NoError(t, rows.Scan(&hash))
					if len(hash) > 0 {
						old = append(old, hash)
					}
				}
				require.NoError(t, rows.Err())
				require.NoError(t, rows.Close())
				require.ElementsMatch(t, old, got, "era%d snapshot%d boundary%d", era, snapshot, boundary)
				require.Contains(t, got, zero.Bytes(), "no UTxO is needed to enumerate a pool")
				require.Contains(t, got, funded.Bytes())
				if snapshot >= 1700 {
					require.Contains(t, got, future.Bytes())
				} else {
					require.NotContains(t, got, future.Bytes())
				}
				require.Contains(t, got, unregistered.Bytes(), "pool registration must not narrow the denominator")
				require.NotContains(t, got, inactive.Bytes())
				reapApplies := snapshot >= 2000 || (era >= 7 && boundary >= 2000)
				if reapApplies {
					require.NotContains(t, got, reaped.Bytes())
				} else {
					require.Contains(t, got, reaped.Bytes())
				}
				require.Zero(t, delegatedPoolStakeReads(t, store.writeDB, actual.query, actual.args), "enumerating pools must not open output or stake indices")
				if era == 5 {
					require.Positive(t, delegatedPoolStakeReads(t, store.writeDB, legacy, args), "the legacy pointer branch demonstrates the removed work")
				}
			}
		})
	}
}

// Embedding the interface makes any accidental use of live UTxO methods fail;
// the past-tip guard must return before attempting to read live stake.
type delegatedPoolLiveGuard struct{ types.LiveUtxoSource }

func TestDelegatedPoolEnumerationKeepsReadGuards(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	_, err := store.GetEpochBoundaryDelegatedPoolKeyHashes(math.MaxUint64, 0, nil)
	require.Error(t, err)
	require.NoError(t, store.SetTip(ochainsync.Tip{Point: ocommon.Point{Slot: 2000, Hash: bytes.Repeat([]byte{1}, 32)}}, nil))
	store.liveUtxo = delegatedPoolLiveGuard{}
	_, err = store.GetEpochBoundaryDelegatedPoolKeyHashes(1000, 0, nil)
	require.ErrorIs(t, err, errLiveUtxoAsOf)
}
