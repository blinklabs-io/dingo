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

package dingo

import (
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/ledger/leader"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leaderScheduleTestEpoch is the fixture ledger's current epoch.
const leaderScheduleTestEpoch = 7

type leaderScheduleFixture struct {
	node  *Node
	store leader.ScheduleStore
	// pool is the node's first block producer pool, second the other one.
	pool   lcommon.PoolKeyHash
	second lcommon.PoolKeyHash
}

// newLeaderScheduleFixture builds a two-pool block producer over a database in
// a temporary directory, with a ledger whose current epoch is
// leaderScheduleTestEpoch.
func newLeaderScheduleFixture(t *testing.T) leaderScheduleFixture {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewReleasedDatabase(
		t, &database.Config{DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(db) })
	const conwayEra, slotLength, epochLength = 6, 1000, 100
	for epoch := uint64(0); epoch <= leaderScheduleTestEpoch; epoch++ {
		require.NoError(t, db.SetEpoch(
			epoch*epochLength, epoch, nil, nil, nil, nil,
			conwayEra, slotLength, epochLength, nil,
		))
	}
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"),
		"preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	cm, err := chain.NewManager(t.Context(), db, nil)
	require.NoError(t, err)
	ls, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database:          db,
		UtxoSet:           livesettest.OpenLedgerDB(t, db),
		ChainManager:      cm,
		Logger:            logger,
		CardanoNodeConfig: nodeCfg,
		Network:           "preview",
	})
	require.NoError(t, err)
	require.NoError(t, ls.PrepareEpochCacheForStartup(t.Context()))
	require.Equal(t, uint64(leaderScheduleTestEpoch), ls.CurrentEpoch())

	vrf, kes, opcert := devnetCredPaths(t)
	creds := forging.NewPoolCredentials()
	require.NoError(t, creds.LoadFromFiles(vrf, kes, opcert))
	t.Cleanup(creds.Close)

	f := leaderScheduleFixture{
		node:   &Node{db: db, ledgerState: ls},
		store:  leader.NewChainStateScheduleStore(db),
		pool:   lcommon.PoolKeyHash(creds.GetPoolID()),
		second: lcommon.PoolKeyHash{0x02},
	}
	f.node.config.logger = logger
	f.node.blockProducerCreds.Store(creds)
	f.node.multiPool.producers = []*poolProducer{
		{poolID: lcommon.PoolId(f.second).String()},
	}
	return f
}

func (f leaderScheduleFixture) save(
	t *testing.T,
	epoch uint64,
	pool lcommon.PoolKeyHash,
	slots ...uint64,
) {
	t.Helper()
	schedule := leader.NewSchedule(epoch, pool, 11, 22, []byte{0xab, 0xcd})
	schedule.EpochStartSlot = epoch * 100
	schedule.EpochSlotCount = 100
	for _, slot := range slots {
		schedule.AddLeaderSlot(slot)
	}
	require.NoError(t, f.store.SaveSchedule(schedule))
}

func (f leaderScheduleFixture) get(target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	f.node.LeaderScheduleHandler().ServeHTTP(
		rec, httptest.NewRequest(http.MethodGet, target, nil),
	)
	return rec
}

func TestLeaderScheduleEndpointServesPersistedRecords(t *testing.T) {
	t.Parallel()
	f := newLeaderScheduleFixture(t)
	f.save(t, leaderScheduleTestEpoch, f.pool, 710, 740)
	// The second pool leads no slot in this epoch.
	f.save(t, leaderScheduleTestEpoch, f.second)
	f.save(t, leaderScheduleTestEpoch-1, f.pool, 605)

	record := func(epoch, pool, start, slots string) string {
		return `{"format_version":` +
			strconv.Itoa(leader.ScheduleFormatVersion) +
			`,"consensus_identity":"` + leader.NewSchedule(
			0, f.pool, 0, 0, nil,
		).ConsensusIdentity +
			`","epoch":` + epoch + `,"pool_id":"` + pool +
			`","pool_stake":11,"total_stake":22,"epoch_nonce":"abcd",` +
			`"epoch_start_slot":` + start + `,"epoch_slot_count":100,` +
			`"era_id":0,"leader_slots":` + slots + `}`
	}
	first := hex.EncodeToString(f.pool[:])
	second := hex.EncodeToString(f.second[:])

	for _, tc := range []struct {
		name   string
		target string
		want   string
	}{
		{
			"current epoch, one entry per local pool",
			"/leader/schedule",
			record("7", first, "700", "[710,740]") + "," +
				record("7", second, "700", "[]"),
		},
		{
			"selected epoch, pools without a record omitted",
			"/leader/schedule?epoch=6",
			record("6", first, "600", "[605]"),
		},
	} {
		rec := f.get(tc.target)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", tc.name, rec.Body)
		assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
		assert.JSONEq(
			t, `{"schedules":[`+tc.want+`]}`, rec.Body.String(), tc.name,
		)
	}
}

func TestLeaderScheduleEndpointErrors(t *testing.T) {
	t.Parallel()
	f := newLeaderScheduleFixture(t)
	f.save(t, leaderScheduleTestEpoch, f.pool, 710)

	for _, tc := range []struct {
		target string
		want   int
	}{
		{"/leader/schedule?epoch=8", http.StatusNotFound},
		{"/leader/schedule?epoch=", http.StatusBadRequest},
		{"/leader/schedule?epoch=abc", http.StatusBadRequest},
		{"/leader/schedule?epoch=-1", http.StatusBadRequest},
		{"/leader/schedule?epoch=7.5", http.StatusBadRequest},
		{"/leader/schedule?epoch=18446744073709551616", http.StatusBadRequest},
		{"/leader/schedule?epoch=7&epoch=8", http.StatusBadRequest},
		{"/leader/schedule?epoch=%zz", http.StatusBadRequest},
	} {
		rec := f.get(tc.target)
		assert.Equal(t, tc.want, rec.Code, "%s: %s", tc.target, rec.Body)
	}
}

// A relay has no pool of its own, so no schedule is persisted for it.
func TestLeaderScheduleEndpointWithoutProducerPools(t *testing.T) {
	t.Parallel()
	f := newLeaderScheduleFixture(t)
	f.save(t, leaderScheduleTestEpoch, f.pool, 710)
	f.node.blockProducerCreds.Store(nil)
	f.node.multiPool.producers = nil

	rec := f.get("/leader/schedule")
	assert.Equal(t, http.StatusNotFound, rec.Code, "%s", rec.Body)
}

// Startup, shutdown, restore and truncate replace the database and ledger, so
// neither is read while one of them runs.
func TestLeaderScheduleEndpointDuringLifecycleOperation(t *testing.T) {
	t.Parallel()
	f := newLeaderScheduleFixture(t)
	f.save(t, leaderScheduleTestEpoch, f.pool, 710)

	f.node.liveLifecycleMu.Lock()
	rec := f.get("/leader/schedule")
	f.node.liveLifecycleMu.Unlock()
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "%s", rec.Body)

	assert.Equal(t, http.StatusOK, f.get("/leader/schedule").Code)
}

func TestLeaderScheduleEndpointHidesLoadErrors(t *testing.T) {
	t.Parallel()
	f := newLeaderScheduleFixture(t)
	key := types.LeaderScheduleChainStatePrefix +
		hex.EncodeToString(f.pool[:]) + ":7"
	require.NoError(t, f.node.db.SetChainStateSynced(key, "not json"))

	rec := f.get("/leader/schedule")
	require.Equal(t, http.StatusInternalServerError, rec.Code, "%s", rec.Body)
	assert.NotContains(t, rec.Body.String(), key)
}
