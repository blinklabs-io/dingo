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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// BenchmarkRewardStakeInputDeltaHistory measures an all-credential capture
// against historical span indexes with a bounded private cache. Each sample
// rolls back to the same base so b.N cannot change its history depth.
func BenchmarkRewardStakeInputDeltaHistory(b *testing.B) {
	b.StopTimer()
	const credentials = 20000
	store, _ := newWALSQLiteStore(b)
	_, err := store.writeDB.Exec(`PRAGMA journal_mode=OFF;
CREATE TEMP TABLE capture_seed (credential_tag INTEGER, staking_key BLOB, pool_key_hash BLOB)`)
	require.NoError(b, err)
	tx, err := store.writeDB.BeginTx(context.Background(), nil)
	require.NoError(b, err)
	stmt, err := tx.Prepare("INSERT INTO capture_seed VALUES (?, ?, ?)")
	require.NoError(b, err)
	refs := make([]models.StakeCredentialRef, credentials)
	rows := make([]*models.RewardStakeInput, credentials)
	for i := range credentials {
		tag, key, pool := uint8(i%2), deltaCredKey(i), deltaPoolKey(i%50)
		_, err := stmt.Exec(tag, key, pool)
		require.NoError(b, err)
		refs[i] = models.NewStakeCredentialRef(tag, key)
		rows[i] = &models.RewardStakeInput{
			Epoch:         201,
			CapturedSlot:  20100,
			BoundarySlot:  20101,
			CredentialTag: tag,
			StakingKey:    key,
			PoolKeyHash:   pool,
			Stake:         types.Uint64(1201),
			Registered:    true,
		}
	}
	require.NoError(b, stmt.Close())
	require.NoError(b, tx.Commit())
	setup := []string{`
WITH RECURSIVE e(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM e WHERE n<200)
INSERT INTO reward_stake_input_span
(pool_key_hash,staking_key,credential_tag,first_epoch,last_epoch,stake,owner,registered)
SELECT pool_key_hash,staking_key,credential_tag,n,
 CASE WHEN n=200 THEN 9223372036854775807 ELSE n END,
 CAST(1000+n AS TEXT),FALSE,TRUE FROM e CROSS JOIN capture_seed`,
		"INSERT INTO reward_stake_input_epoch VALUES (200,20000,20001,20000)",
		`INSERT INTO reward_stake_capture_base (id,epoch,valid,base_epoch,expiry_epoch)
 VALUES (1,201,FALSE,200,0)`,
		"DROP TABLE capture_seed", "PRAGMA journal_mode=WAL",
		"PRAGMA cache_size=-65536", "PRAGMA mmap_size=0",
	}
	for _, query := range setup {
		_, err := store.writeDB.Exec(query)
		require.NoError(b, err, query)
	}
	for range b.N {
		_, err := store.writeDB.Exec("PRAGMA shrink_memory")
		require.NoError(b, err)
		txn := store.Transaction(context.Background())
		b.StartTimer()
		err = store.SaveRewardStakeInputDelta(
			201,
			20100,
			20101,
			rows,
			refs,
			nil,
			txn,
		)
		b.StopTimer()
		require.NoError(b, err)
		require.NoError(b, txn.Rollback())
	}
	b.ReportMetric(credentials, "credentials/op")
}
