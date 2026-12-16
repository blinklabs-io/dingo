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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/ledger/leader"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeLeaderScheduleSource serves persisted schedules from a map of epoch to
// the per-pool schedules, the way the node does: the current epoch when no
// epoch is requested, and ErrLeaderScheduleNotFound for an epoch no pool
// has a record for.
type fakeLeaderScheduleSource struct {
	currentEpoch uint64
	schedules    map[uint64][]*leader.Schedule
	err          error

	mu        sync.Mutex
	requested []*uint64
}

func (f *fakeLeaderScheduleSource) PersistedLeaderSchedules(
	epoch *uint64,
) ([]json.RawMessage, error) {
	f.mu.Lock()
	f.requested = append(f.requested, epoch)
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	target := f.currentEpoch
	if epoch != nil {
		target = *epoch
	}
	var records []json.RawMessage
	for _, schedule := range f.schedules[target] {
		record, err := leader.MarshalScheduleRecord(schedule)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf(
			"%w for epoch %d",
			dingo.ErrLeaderScheduleNotFound,
			target,
		)
	}
	return records, nil
}

func testSchedule(
	epoch uint64,
	poolByte byte,
	slots ...uint64,
) *leader.Schedule {
	var pool lcommon.PoolKeyHash
	for i := range pool {
		pool[i] = poolByte
	}
	schedule := leader.NewSchedule(
		epoch,
		pool,
		1000,
		100000,
		[]byte{0xab, 0xcd},
	)
	schedule.EpochStartSlot = epoch * 432000
	schedule.EpochSlotCount = 432000
	schedule.EraID = 6
	for _, slot := range slots {
		schedule.AddLeaderSlot(slot)
	}
	return schedule
}

type leaderScheduleBody struct {
	Schedules []map[string]json.RawMessage `json:"schedules"`
	Error     string                       `json:"error"`
}

func getLeaderSchedule(
	t *testing.T,
	srv *http.Server,
	target string,
) (*httptest.ResponseRecorder, leaderScheduleBody) {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(
		rec,
		httptest.NewRequest(http.MethodGet, target, nil),
	)
	var body leaderScheduleBody
	if rec.Header().Get("Content-Type") == "application/json" {
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	}
	return rec, body
}

func leaderScheduleTestServer(
	enabled bool,
	source leaderScheduleSource,
) *http.Server {
	return newMetricsServer(&config.Config{
		MetricsPort:            12798,
		LeaderScheduleEndpoint: enabled,
	}, source)
}

func TestLeaderScheduleEndpointDisabledByDefault(t *testing.T) {
	t.Parallel()

	source := &fakeLeaderScheduleSource{
		currentEpoch: 10,
		schedules: map[uint64][]*leader.Schedule{
			10: {testSchedule(10, 1, 4320001)},
		},
	}
	srv := leaderScheduleTestServer(false, source)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(
		rec,
		httptest.NewRequest(http.MethodGet, leaderSchedulePath, nil),
	)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Empty(t, source.requested, "disabled endpoint read the store")

	// Enabled but with no source, as for a node that was never built.
	srv = leaderScheduleTestServer(true, nil)
	rec = httptest.NewRecorder()
	srv.Handler.ServeHTTP(
		rec,
		httptest.NewRequest(http.MethodGet, leaderSchedulePath, nil),
	)
	assert.Equal(t, http.StatusNotFound, rec.Code)
}

func TestLeaderScheduleEndpointNeedsMetricsPort(t *testing.T) {
	t.Parallel()

	srv := newMetricsServer(&config.Config{
		LeaderScheduleEndpoint: true,
	}, &fakeLeaderScheduleSource{})
	assert.Nil(t, srv)
}

func TestLeaderScheduleEndpointCurrentEpoch(t *testing.T) {
	t.Parallel()

	source := &fakeLeaderScheduleSource{
		currentEpoch: 10,
		schedules: map[uint64][]*leader.Schedule{
			10: {testSchedule(10, 1, 4320003, 4320007)},
			11: {testSchedule(11, 1, 4752000)},
		},
	}
	srv := leaderScheduleTestServer(true, source)
	rec, body := getLeaderSchedule(t, srv, leaderSchedulePath)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	require.Len(t, source.requested, 1)
	assert.Nil(t, source.requested[0], "no ?epoch must ask for the current epoch")
	require.Len(t, body.Schedules, 1)
	record := body.Schedules[0]
	for _, field := range []string{
		"format_version",
		"consensus_identity",
		"epoch",
		"pool_id",
		"pool_stake",
		"total_stake",
		"epoch_nonce",
		"epoch_start_slot",
		"epoch_slot_count",
		"era_id",
		"leader_slots",
	} {
		assert.Contains(t, record, field)
	}
	assert.JSONEq(t, `10`, string(record["epoch"]))
	assert.JSONEq(t, `[4320003,4320007]`, string(record["leader_slots"]))
	assert.JSONEq(
		t,
		`"01010101010101010101010101010101010101010101010101010101"`,
		string(record["pool_id"]),
	)
	assert.JSONEq(t, `"abcd"`, string(record["epoch_nonce"]))
}

func TestLeaderScheduleEndpointSelectsEpoch(t *testing.T) {
	t.Parallel()

	source := &fakeLeaderScheduleSource{
		currentEpoch: 10,
		schedules: map[uint64][]*leader.Schedule{
			10: {testSchedule(10, 1, 4320001)},
			11: {testSchedule(11, 1)},
		},
	}
	srv := leaderScheduleTestServer(true, source)
	rec, body := getLeaderSchedule(t, srv, leaderSchedulePath+"?epoch=11")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, source.requested, 1)
	require.NotNil(t, source.requested[0])
	assert.Equal(t, uint64(11), *source.requested[0])
	require.Len(t, body.Schedules, 1)
	assert.JSONEq(t, `11`, string(body.Schedules[0]["epoch"]))
	// A schedule with no leader slots is an empty array, never null.
	assert.JSONEq(t, `[]`, string(body.Schedules[0]["leader_slots"]))
}

func TestLeaderScheduleEndpointNotFound(t *testing.T) {
	t.Parallel()

	source := &fakeLeaderScheduleSource{
		currentEpoch: 10,
		schedules: map[uint64][]*leader.Schedule{
			10: {testSchedule(10, 1, 4320001)},
		},
	}
	srv := leaderScheduleTestServer(true, source)
	rec, body := getLeaderSchedule(t, srv, leaderSchedulePath+"?epoch=12")
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	assert.NotEmpty(t, body.Error)
	assert.Empty(t, body.Schedules)
}

func TestLeaderScheduleEndpointRejectsInvalidEpoch(t *testing.T) {
	t.Parallel()

	for _, query := range []string{
		"?epoch=",
		"?epoch=abc",
		"?epoch=-1",
		"?epoch=1.5",
		"?epoch=18446744073709551616",
	} {
		t.Run(query, func(t *testing.T) {
			t.Parallel()

			source := &fakeLeaderScheduleSource{currentEpoch: 10}
			srv := leaderScheduleTestServer(true, source)
			rec, body := getLeaderSchedule(
				t,
				srv,
				leaderSchedulePath+query,
			)
			assert.Equal(t, http.StatusBadRequest, rec.Code)
			assert.Equal(
				t,
				"application/json",
				rec.Header().Get("Content-Type"),
			)
			assert.NotEmpty(t, body.Error)
			assert.Empty(t, source.requested, "an invalid epoch read the store")
		})
	}
}

func TestLeaderScheduleEndpointUnavailable(t *testing.T) {
	t.Parallel()

	source := &fakeLeaderScheduleSource{
		err: fmt.Errorf(
			"%w: node is not a block producer",
			dingo.ErrLeaderScheduleUnavailable,
		),
	}
	srv := leaderScheduleTestServer(true, source)
	rec, body := getLeaderSchedule(t, srv, leaderSchedulePath)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.NotEmpty(t, body.Error)

	source = &fakeLeaderScheduleSource{err: errors.New("decode failed")}
	srv = leaderScheduleTestServer(true, source)
	rec, body = getLeaderSchedule(t, srv, leaderSchedulePath)
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	assert.NotEmpty(t, body.Error)
}

func TestLeaderScheduleEndpointMultiPool(t *testing.T) {
	t.Parallel()

	source := &fakeLeaderScheduleSource{
		currentEpoch: 10,
		schedules: map[uint64][]*leader.Schedule{
			10: {
				testSchedule(10, 1, 4320001),
				testSchedule(10, 2, 4320002, 4320005),
			},
		},
	}
	srv := leaderScheduleTestServer(true, source)
	rec, body := getLeaderSchedule(t, srv, leaderSchedulePath)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, body.Schedules, 2)
	assert.JSONEq(
		t,
		`"01010101010101010101010101010101010101010101010101010101"`,
		string(body.Schedules[0]["pool_id"]),
	)
	assert.JSONEq(
		t,
		`"02020202020202020202020202020202020202020202020202020202"`,
		string(body.Schedules[1]["pool_id"]),
	)
	assert.JSONEq(
		t,
		`[4320002,4320005]`,
		string(body.Schedules[1]["leader_slots"]),
	)
}

func TestLeaderScheduleEndpointRejectsWrites(t *testing.T) {
	t.Parallel()

	source := &fakeLeaderScheduleSource{currentEpoch: 10}
	srv := leaderScheduleTestServer(true, source)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(
		rec,
		httptest.NewRequest(http.MethodPost, leaderSchedulePath, nil),
	)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	assert.Empty(t, source.requested)
}
