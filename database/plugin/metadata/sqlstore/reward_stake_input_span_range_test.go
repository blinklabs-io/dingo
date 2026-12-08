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
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// TestSpanLastEpochsFromNamesAtMostTheBound checks that the values a pool-range
// read names, the open sentinel included, never exceed maxSpanRangeLastEpochs.
func TestSpanLastEpochsFromNamesAtMostTheBound(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		newest   int64
		wantNil  bool
		wantSize int
	}{
		{name: "sentinel_and_63_closures", newest: maxSpanRangeLastEpochs - 1, wantSize: maxSpanRangeLastEpochs},
		{name: "sentinel_and_64_closures", newest: maxSpanRangeLastEpochs, wantNil: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordingSQLiteStore(t)
			_, err := store.writeDB.ExecContext(t.Context(), `INSERT INTO reward_stake_input_span(
pool_key_hash, staking_key, credential_tag, first_epoch, last_epoch, stake, owner, registered
) VALUES (?, ?, 0, 1, ?, '1', FALSE, TRUE)`,
				deltaPoolKey(0), deltaCredKey(0), tc.newest)
			require.NoError(t, err)
			db, ctx, err := store.readDBFromTxn(nil)
			require.NoError(t, err)
			lasts, err := store.spanLastEpochsFrom(ctx, db, 1)
			require.NoError(t, err)
			if tc.wantNil {
				require.Nil(t, lasts, "more values than the bound fall back to the range")
				return
			}
			require.Len(t, lasts, tc.wantSize)
		})
	}
}

// spanRangeSnapshotGuard commits a capture before the span read, after the
// last_epoch values it names were read.
type spanRangeSnapshotGuard struct {
	lookups int
	capture func() error
}

func (g *spanRangeSnapshotGuard) CheckStatement(query string) error {
	if g.capture == nil {
		return nil
	}
	if strings.Contains(query, "SELECT MAX(last_epoch) FROM reward_stake_input_span") {
		g.lookups++
	}
	if !strings.Contains(query, "owner, registered FROM reward_stake_input_span") {
		return nil
	}
	if g.lookups != 1 {
		return fmt.Errorf("span read after %d last_epoch lookups", g.lookups)
	}
	capture := g.capture
	g.capture = nil
	return capture()
}

// Without a caller transaction the pool-range read lists the last_epoch values
// a covering span can hold and then reads the spans in a second statement. A
// capture committing between them closes an open span at an epoch the list
// does not name; both statements must read one snapshot so the credential
// still appears.
func TestStakeInputPoolRangeReadHoldsOneSnapshotWithoutTxn(t *testing.T) {
	t.Parallel()
	dsn := "file:" + filepath.Join(t.TempDir(), "span_range.db") +
		"?_pragma=synchronous(OFF)&_pragma=journal_mode(WAL)" +
		"&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
	writeDB, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	writeDB.SetMaxOpenConns(1)
	guard := &spanRangeSnapshotGuard{}
	readDB, err := OpenGuardedDB("sqlite", dsn, "sqlite", false, guard)
	require.NoError(t, err)
	readDB.SetMaxOpenConns(2)
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	store, err := New(Config{
		WriteDB:         writeDB,
		ReadDB:          readDB,
		Dialect:         SQLiteDialect(),
		Migrations:      registry,
		MigrationLocker: migrations.NewProcessLocker(),
	})
	require.NoError(t, err)
	require.NoError(t, store.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	set := func(epoch uint64, stake uint64) []*models.RewardStakeInput {
		ret := make([]*models.RewardStakeInput, 0, 3)
		for cred := range 3 {
			ret = append(ret, &models.RewardStakeInput{
				Epoch: epoch, PoolKeyHash: deltaPoolKey(1),
				StakingKey: deltaCredKey(cred),
				Stake:      types.Uint64(stake + uint64(cred)),
				Registered: true, CapturedSlot: epoch * 100,
				BoundarySlot: epoch*100 + 10,
			})
		}
		return ret
	}
	// Epoch 1 closes at 1; the epoch 2 values stay open through epoch 3.
	require.NoError(t, store.SaveRewardStakeInputSet(1, set(1, 1000), nil))
	require.NoError(t, store.SaveRewardStakeInputSet(2, set(2, 2000), nil))
	require.NoError(t, store.SaveRewardStakeInputSet(3, set(3, 2000), nil))
	guard.capture = func() error {
		// Closes the open spans at epoch 3, a value the read did not name.
		return store.SaveRewardStakeInputSet(4, set(4, 4000), nil)
	}

	got, err := store.GetRewardStakeInputsInPoolKeyHashRange(
		2, deltaPoolKey(1), deltaPoolKey(1), nil,
	)
	require.NoError(t, err)
	require.Nil(t, guard.capture, "the capture must have committed")
	require.Len(t, got, 3, "every credential of the snapshot the read began on")
	for i, input := range got {
		require.Equal(t, uint64(2), input.Epoch)
		require.Equal(t, types.Uint64(2000+uint64(i)), input.Stake)
	}
}
