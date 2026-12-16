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
	"net/http"
	"strconv"

	"github.com/blinklabs-io/dingo"
)

// leaderSchedulePath is where the metrics listener serves the persisted
// leader schedules when leaderScheduleEndpoint is enabled.
const leaderSchedulePath = "/leader/schedule"

// leaderScheduleSource is what the leader schedule endpoint reads;
// *dingo.Node implements it.
type leaderScheduleSource interface {
	PersistedLeaderSchedules(epoch *uint64) ([]json.RawMessage, error)
}

var _ leaderScheduleSource = (*dingo.Node)(nil)

type leaderScheduleResponse struct {
	Schedules []json.RawMessage `json:"schedules"`
}

type leaderScheduleError struct {
	Error string `json:"error"`
}

// leaderScheduleHandler serves the persisted leader schedules of the node's
// own pools for the current epoch, or for ?epoch=N.
func leaderScheduleHandler(source leaderScheduleSource) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var epoch *uint64
		if r.URL.Query().Has("epoch") {
			v, err := strconv.ParseUint(r.URL.Query().Get("epoch"), 10, 64)
			if err != nil {
				writeLeaderScheduleJSON(
					w,
					http.StatusBadRequest,
					leaderScheduleError{Error: "invalid epoch"},
				)
				return
			}
			epoch = &v
		}
		schedules, err := source.PersistedLeaderSchedules(epoch)
		switch {
		case err == nil:
			if schedules == nil {
				schedules = []json.RawMessage{}
			}
			writeLeaderScheduleJSON(
				w,
				http.StatusOK,
				leaderScheduleResponse{Schedules: schedules},
			)
		case errors.Is(err, dingo.ErrLeaderScheduleNotFound):
			writeLeaderScheduleJSON(
				w,
				http.StatusNotFound,
				leaderScheduleError{Error: err.Error()},
			)
		case errors.Is(err, dingo.ErrLeaderScheduleUnavailable):
			writeLeaderScheduleJSON(
				w,
				http.StatusServiceUnavailable,
				leaderScheduleError{Error: err.Error()},
			)
		default:
			writeLeaderScheduleJSON(
				w,
				http.StatusInternalServerError,
				leaderScheduleError{Error: err.Error()},
			)
		}
	})
}

func writeLeaderScheduleJSON(w http.ResponseWriter, status int, body any) {
	payload, err := json.Marshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}
