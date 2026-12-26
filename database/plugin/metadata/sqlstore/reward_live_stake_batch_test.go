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
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

// populateRewardLiveStakeBatchFixture writes stake keys under both
// credential tags in SQL index order, including keys that are byte prefixes
// of one another. Some keys have an account only, some a live UTxO only, and
// some both; every third account delegates, some more than once. It writes
// only through dialect-translated statements, so it runs on every dialect.
func populateRewardLiveStakeBatchFixture(t testing.TB, store *Store) []models.StakeCredentialRef {
	t.Helper()
	address := []byte(
		"addr_test1qz2fxv2umyhttkxyxp8x0dlpdt3k6cwng5pxj3jhsydzer3jcu5d8ps7zex2k2xt3uqxgjqnnj83ws8lhrn648jjxtwq2ytjqp",
	)
	keys := make([]models.StakeCredentialRef, 0)
	for tag := range uint8(2) {
		for index := range 12 {
			base := []byte{byte(index / 3)}
			for extension := range index % 3 {
				base = append(base, byte(extension))
			}
			keys = append(keys, models.NewStakeCredentialRef(tag, base))
		}
	}
	db := store.instrumentedQueryer(store.writeDB)
	var utxos []models.Utxo
	for index, ref := range keys {
		hasAccount := index%4 != 3
		hasUtxo := index%4 != 0
		pooled := hasAccount && index%3 == 0
		if hasAccount {
			account := &models.Account{
				StakingKey: ref.Key, CredentialTag: ref.Tag,
				AddedSlot: uint64(10 + index), CreatedSlot: uint64(10 + index),
				Reward: types.Uint64(uint64(index)), Active: index%5 != 0,
			}
			if pooled {
				account.Pool = []byte{0xa0, byte(index % 2)}
			}
			require.NoError(t, store.ImportAccount(account, nil))
		}
		if hasUtxo {
			for output := range 1 + index%3 {
				txID := make([]byte, 32)
				txID[0], txID[1], txID[2] = ref.Tag, byte(index), byte(output)
				utxos = append(utxos, models.Utxo{
					TxId: txID, OutputIdx: uint32(output), Address: address,
					StakingKey: ref.Key, CredentialTag: ref.Tag,
					AddedSlot: uint64(100 + index),
					Amount:    types.Uint64(uint64(1000*index + output)),
				})
			}
		}
		if !pooled {
			continue
		}
		assignments := []struct {
			pool []byte
			slot int
		}{{[]byte{0xa0, byte(index % 2)}, 20 + index}}
		if index%2 == 0 {
			assignments = append(assignments, struct {
				pool []byte
				slot int
			}{[]byte{0xa0, 0x09}, 30 + index})
		}
		for _, assignment := range assignments {
			_, err := db.ExecContext(t.Context(), `
INSERT INTO stake_delegation
    (staking_key, credential_tag, pool_key_hash, certificate_id, added_slot)
VALUES (?, ?, ?, NULL, ?)`,
				ref.Key, ref.Tag, assignment.pool, assignment.slot,
			)
			require.NoError(t, err)
		}
	}
	require.NoError(t, store.ImportUtxos(utxos, nil))
	return keys
}

// testRewardLiveStakeBatchBoundaries compares the production range writer
// at different cuts against a single-pass rebuild. It also checks the exact
// SQL cut keys, including the empty tail after an exactly full batch.
func testRewardLiveStakeBatchBoundaries(t *testing.T, store *Store) {
	keys := populateRewardLiveStakeBatchFixture(t, store)
	require.NoError(t, store.RebuildRewardLiveStake(500, nil))
	want := readRewardLiveStakeSnapshot(t, store)
	require.Len(t, want, len(keys))

	for _, width := range []int{1, 2, 3, 5, 7, len(keys) - 1, len(keys)} {
		t.Run(strconv.Itoa(width), func(t *testing.T) {
			txn := store.Transaction(t.Context())
			defer txn.Rollback() //nolint:errcheck // Commit closes the transaction on success.
			db, ctx, err := store.dbFromTxn(txn)
			require.NoError(t, err)
			// Every key must be rewritten. Keep the existing rows so an
			// omitted range is also visible as a stale updated_slot.
			_, err = db.ExecContext(ctx, "UPDATE reward_live_stake SET updated_slot = 0")
			require.NoError(t, err)

			upserter := store.newRewardLiveStakeUpserter(db)
			var lo *stakeKeyBound
			for start := 0; ; start += width {
				hi, err := nextRewardLiveStakeBatchEnd(ctx, db, lo, width)
				require.NoError(t, err)
				end := min(start+width, len(keys))
				if end-start < width {
					require.Nil(t, hi, "tail after key %d", start)
				} else {
					key := keys[end-1]
					require.Equal(t, &stakeKeyBound{tag: key.Tag, key: key.Key}, hi,
						"upper bound after key %d", start)
				}
				rows, err := store.rebuildRewardLiveStakeRange(
					ctx, db, upserter, stakeKeyRange{lo: lo, hi: hi}, 500,
				)
				require.NoError(t, err)
				require.Equal(t, end-start, rows)
				if hi == nil {
					break
				}
				lo = hi
			}
			require.NoError(t, upserter.Close())
			require.NoError(t, txn.Commit())
			require.Equal(t, want, readRewardLiveStakeSnapshot(t, store))
		})
	}
}

func TestRebuildRewardLiveStakeBatchBoundaries(t *testing.T) {
	t.Parallel()
	testRewardLiveStakeBatchBoundaries(t, newAPIModeSQLiteStore(t, nil))
}

type stakeBatchCuts struct {
	args [][]any
}

type stakeBatchConnector struct {
	recordingConnector
	cuts *stakeBatchCuts
}

func (c stakeBatchConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.recordingConnector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &stakeBatchConn{recordingConn: conn.(*recordingConn), cuts: c.cuts}, nil
}

type stakeBatchConn struct {
	*recordingConn
	cuts *stakeBatchCuts
}

func (c *stakeBatchConn) QueryContext(
	ctx context.Context, query string, args []driver.NamedValue,
) (driver.Rows, error) {
	if strings.HasSuffix(query, "ORDER BY credential_tag, staking_key\nLIMIT 1 OFFSET ?") {
		values := make([]any, len(args))
		for i, arg := range args {
			if key, ok := arg.Value.([]byte); ok {
				values[i] = bytes.Clone(key)
			} else {
				values[i] = arg.Value
			}
		}
		c.cuts.args = append(c.cuts.args, values)
	}
	return c.recordingConn.QueryContext(ctx, query, args)
}

func newStakeBatchSQLiteStore(t *testing.T, cuts *stakeBatchCuts) *Store {
	t.Helper()
	dsn := fmt.Sprintf("file:live_stake_batch_%d?mode=memory&cache=shared",
		testStoreSequence.Add(1))
	seedMigratedSQLiteDSN(t, dsn)
	db := sql.OpenDB(stakeBatchConnector{
		recordingConnector: recordingConnector{dsn: dsn, recorder: &statementRecorder{}},
		cuts:               cuts,
	})
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	store, err := New(Config{
		WriteDB:         db,
		Dialect:         SQLiteDialect(),
		StorageMode:     types.StorageModeAPI,
		Migrations:      registry,
		MigrationLocker: migrations.NewProcessLocker(),
	})
	require.NoError(t, err)
	require.NoError(t, store.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func TestRebuildRewardLiveStakeAtNativeBatchBoundary(t *testing.T) {
	t.Parallel()
	cuts := &stakeBatchCuts{}
	store := newStakeBatchSQLiteStore(t, cuts)
	keys := populateRewardLiveStakeBatchFixture(t, store)
	require.NoError(t, store.RebuildRewardLiveStake(500, nil))
	want := readRewardLiveStakeSnapshot(t, store)
	require.Len(t, want, len(keys))

	// The seventh key is the tag-0 prefix 02. Insert account-only keys
	// between the sixth and seventh keys so the native batch ends at 02
	// and the next one starts with its extensions.
	prefix := keys[6]
	const padding = rewardLiveStakeRebuildBatch - 7
	_, err := store.writeDB.ExecContext(t.Context(), `
WITH RECURSIVE padding(n) AS (
    SELECT 1 UNION ALL SELECT n + 1 FROM padding WHERE n < ?
)
INSERT INTO account (credential_tag, staking_key, added_slot, created_slot, reward, active)
SELECT 0, CAST(X'017F' || printf('%08x', n) AS BLOB), 9, 9, '1', TRUE FROM padding
`, padding)
	require.NoError(t, err)

	before := len(cuts.args)
	require.NoError(t, store.RebuildRewardLiveStake(500, nil))
	offset := int64(rewardLiveStakeRebuildBatch - 1)
	tag := int64(prefix.Tag)
	// The resumed cut binds the account arm's (tag, key) row bound and the
	// credential-driven UTxO source's hash bound for the tag-0 arm; the
	// tag-1 arm lies wholly after the bound and binds nothing.
	require.Equal(t, [][]any{
		{offset},
		{tag, prefix.Key, prefix.Key, offset},
	}, cuts.args[before:], "the rebuild must resume from the 20,000th key")

	got := readRewardLiveStakeSnapshot(t, store)
	require.Equal(t, len(keys)+padding, len(got))
	for key, row := range want {
		require.Equal(t, row, got[key])
	}
	for n := 1; n <= padding; n++ {
		key := fmt.Sprintf("\x01\x7f%08x", n)
		require.Equal(t, rewardLiveStakeSnapshotRow{
			tag: "0", key: key, utxoStake: "0", rewardStake: "1", totalStake: "1",
			registered: true, updatedSlot: 500,
			calculationVersion: int64(models.RewardStakeCalculationVersion),
		}, snapshotRow(t, got, 0, []byte(key)))
	}
}
