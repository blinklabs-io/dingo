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

package node

import (
	"bytes"
	"database/sql"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// liveStakeHealFixture is an IndexerDB with one active pool and two of its
// delegators, control holding 100 lovelace and other 700, each through a
// live output and the store's own account and UTxO writers.
type liveStakeHealFixture struct {
	consensus, indexer *database.Database
	raw                *sql.DB
	pool, control      []byte
	other              []byte
}

func newLiveStakeHealFixture(t *testing.T) *liveStakeHealFixture {
	t.Helper()
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), Network: "preview",
	})
	require.NoError(t, err)
	indexer, err := dbtest.NewIndexerDatabase(
		t, consensus, dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	raw, err := dbtest.RawSQLiteMetadata(t, indexer)
	require.NoError(t, err)
	f := &liveStakeHealFixture{
		consensus: consensus, indexer: indexer, raw: raw,
		pool:    bytes.Repeat([]byte{0xa1}, 28),
		control: bytes.Repeat([]byte{0xc1}, 28),
		other:   bytes.Repeat([]byte{0xc2}, 28),
	}
	md := indexer.Metadata()
	require.NoError(t, md.ImportPool(
		&models.Pool{PoolKeyHash: f.pool},
		&models.PoolRegistration{PoolKeyHash: f.pool, AddedSlot: 10},
		nil,
	))
	require.NoError(t, md.SetEpoch(2, 0, nil, nil, nil, nil, 0, 1, 100, nil))
	require.NoError(t, md.SetTip(ochainsync.Tip{
		Point:       ocommon.Point{Slot: 25, Hash: []byte("tip")},
		BlockNumber: 1,
	}, nil))
	for i, d := range []struct {
		key    []byte
		amount uint64
	}{{f.control, 100}, {f.other, 700}} {
		require.NoError(t, md.CreateAccount(nil, &models.Account{
			StakingKey: d.key, Pool: f.pool, Active: true, AddedSlot: 1,
		}))
		require.NoError(t, md.CreateUtxo(nil, &models.Utxo{
			Address:    []byte("addr"),
			TxId:       bytes.Repeat([]byte{byte(0x71 + i)}, 32),
			StakingKey: d.key, Amount: types.Uint64(d.amount), AddedSlot: 15,
		}))
	}
	f.requireTotals(t, "seeded", 800, 800, 2)
	return f
}

// requireTotals checks the network total and the pool's live row against
// wantTotal, wantLive and wantDelegators, and the account scan against
// wantLive.
func (f *liveStakeHealFixture) requireTotals(
	t *testing.T,
	stage string,
	wantTotal, wantLive, wantDelegators uint64,
) {
	t.Helper()
	md := f.indexer.Metadata()
	total, err := md.GetActivePoolStakeTotal(nil)
	require.NoError(t, err, stage)
	require.Equal(t, wantTotal, total, "%s: network live stake", stage)
	live, delegators, err := md.GetPoolLiveStakes([][]byte{f.pool}, nil)
	require.NoError(t, err, stage)
	require.Equal(t, wantTotal, live[string(f.pool)],
		"%s: pool live stake row", stage)
	require.Equal(t, wantDelegators, delegators[string(f.pool)],
		"%s: pool live delegators", stage)
	scan, _, err := md.GetStakeByPools([][]byte{f.pool}, nil)
	require.NoError(t, err, stage)
	require.Equal(t, wantLive, scan[string(f.pool)],
		"%s: account scan", stage)
}

func (f *liveStakeHealFixture) buildWriter(t *testing.T) {
	t.Helper()
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	_, err = NewIndexerService(dingo.IndexerWriterDeps{
		Consensus: f.consensus, Indexer: f.indexer, NodeConfig: nodeCfg,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxReadyLagBlocks: 10,
	})
	require.NoError(t, err)
}

// TestIndexerServiceHealsMissingLiveStakeRow removes the delegator's
// reward_live_stake row and leaves pool_live_stake at the sums over the rows
// that remain, the state the pool-live-stake migration builds from such a
// table: the network total reads 100 where the account scan reads 800.
// Building the writer must restore the row, and with it the total.
func TestIndexerServiceHealsMissingLiveStakeRow(t *testing.T) {
	t.Parallel()
	f := newLiveStakeHealFixture(t)
	_, err := f.raw.Exec(
		`DELETE FROM reward_live_stake WHERE staking_key = ?`, f.other,
	)
	require.NoError(t, err)
	_, err = f.raw.Exec(`
UPDATE pool_live_stake SET utxo_stake = 100, delegators = 1
WHERE pool_key_hash = ?`, f.pool)
	require.NoError(t, err)
	f.requireTotals(t, "row missing", 100, 800, 1)

	f.buildWriter(t)
	f.requireTotals(t, "after startup", 800, 800, 2)
}

// TestIndexerServiceHealsDeactivatedLiveStakeRow deactivates the delegator's
// account the way the account writers did before they refreshed
// reward_live_stake, leaving its row registered to the pool, which the
// pool-live-stake migration then sums: the network total reads 800 and two
// delegators where the account scan reads 100. Building the writer must drop
// the inactive account's share and keep the control delegator's.
func TestIndexerServiceHealsDeactivatedLiveStakeRow(t *testing.T) {
	t.Parallel()
	f := newLiveStakeHealFixture(t)
	_, err := f.raw.Exec(`
UPDATE account SET active = FALSE, pool = NULL WHERE staking_key = ?`,
		f.other)
	require.NoError(t, err)
	f.requireTotals(t, "account deactivated", 800, 100, 2)

	f.buildWriter(t)
	f.requireTotals(t, "after startup", 100, 100, 1)
}
