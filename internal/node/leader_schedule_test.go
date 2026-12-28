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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/stretchr/testify/assert"
)

func TestMetricsServerLeaderScheduleRouteIsOptIn(t *testing.T) {
	t.Parallel()
	// A node that has not started answers 503, which only the registered
	// route can produce.
	handler := (&dingo.Node{}).LeaderScheduleHandler()

	for _, tc := range []struct {
		enabled bool
		method  string
		want    int
	}{
		{false, http.MethodGet, http.StatusNotFound},
		{true, http.MethodGet, http.StatusServiceUnavailable},
		{true, http.MethodPost, http.StatusMethodNotAllowed},
	} {
		srv := newMetricsServer(&config.Config{
			MetricsPort:            12798,
			LeaderScheduleEndpoint: tc.enabled,
		}, handler)
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(
			rec, httptest.NewRequest(tc.method, "/leader/schedule", nil),
		)
		assert.Equal(
			t, tc.want, rec.Code,
			"enabled=%v %s", tc.enabled, tc.method,
		)
	}
}
