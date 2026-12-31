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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/leader"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// LeaderScheduleHandler serves the leader schedule records persisted for the
// node's own block producer pools: for the current epoch, or the one named by
// the epoch query parameter. It never computes a schedule.
func (n *Node) LeaderScheduleHandler() http.Handler {
	return http.HandlerFunc(n.serveLeaderSchedule)
}

func (n *Node) serveLeaderSchedule(w http.ResponseWriter, r *http.Request) {
	requested, err := leaderScheduleEpochParam(r.URL.RawQuery)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	db, ls, pools, err := n.leaderScheduleSources()
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	var epoch uint64
	if requested != nil {
		epoch = *requested
	} else {
		epoch = ls.CurrentEpoch()
	}
	var response struct {
		Schedules []*leader.ScheduleRecord `json:"schedules"`
	}
	for _, pool := range pools {
		record, err := leader.LoadScheduleRecord(db, epoch, pool)
		if err != nil {
			n.config.logger.Error(
				"failed to load persisted leader schedule",
				"component", "node",
				"epoch", epoch,
				"error", err,
			)
			http.Error(
				w,
				"failed to load the leader schedule",
				http.StatusInternalServerError,
			)
			return
		}
		if record != nil {
			response.Schedules = append(response.Schedules, record)
		}
	}
	if len(response.Schedules) == 0 {
		http.Error(
			w,
			fmt.Sprintf("no leader schedule persisted for epoch %d", epoch),
			http.StatusNotFound,
		)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	// The status is already sent, so a failed write can only be logged.
	if err := json.NewEncoder(w).Encode(response); err != nil {
		n.config.logger.Debug(
			"failed to write leader schedule response",
			"component", "node",
			"error", err,
		)
	}
}

// leaderScheduleEpochParam returns the epoch a query string names, or nil when
// it names none.
func leaderScheduleEpochParam(rawQuery string) (*uint64, error) {
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return nil, errors.New("malformed query string")
	}
	values, ok := query["epoch"]
	if !ok {
		return nil, nil
	}
	if len(values) == 1 {
		if epoch, err := strconv.ParseUint(values[0], 10, 64); err == nil {
			return &epoch, nil
		}
	}
	return nil, errors.New("epoch must be a single unsigned integer")
}

// leaderScheduleSources reads, under the lifecycle gates, what a schedule
// request needs: the database, the ledger and the node's own pools.
func (n *Node) leaderScheduleSources() (
	*database.Database,
	*ledger.LedgerState,
	[]lcommon.PoolKeyHash,
	error,
) {
	release, err := n.tryLifecycleGates()
	if err != nil {
		return nil, nil, nil, err
	}
	defer release()
	if n.db == nil || n.ledgerState == nil {
		return nil, nil, nil, errors.New("node is not running")
	}
	var pools []lcommon.PoolKeyHash
	if creds := n.blockProducerCreds.Load(); creds != nil {
		pools = append(pools, lcommon.PoolKeyHash(creds.GetPoolID()))
	}
	n.multiPool.mu.Lock()
	defer n.multiPool.mu.Unlock()
	for _, pp := range n.multiPool.producers {
		id, err := lcommon.NewPoolIdFromBech32(pp.poolID)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("pool %s: %w", pp.poolID, err)
		}
		pools = append(pools, lcommon.PoolKeyHash(id))
	}
	return n.db, n.ledgerState, pools, nil
}
