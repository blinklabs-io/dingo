//go:build linux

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

package experiment

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGoRuntimeSamplerCapturesExactExpositionAndEnforcesHTTPBoundary(t *testing.T) {
	t.Parallel()
	for _, status := range []int{200, 302, 500} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(
				http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					require.Equal(t, "/metrics", r.URL.Path)
					require.Equal(t, "text/plain; version=0.0.4", r.Header.Get("Accept"))
					if status == 302 {
						w.Header().Set("Location", "/other")
					}
					w.WriteHeader(status)
					_, err := w.Write([]byte("raw metric\n"))
					require.NoError(t, err)
				}),
			)
			defer server.Close()
			plan := GoRuntimeSampling{
				Address:       strings.TrimPrefix(server.URL, "http://"),
				PeriodNS:      int64(time.Second),
				ReadTimeoutNS: int64(time.Second),
				MaximumBytes:  100,
			}
			require.NoError(t, plan.Validate())
			client := server.Client()
			client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
			raw, err := readGoRuntime(t.Context(), client, plan)
			require.Equal(t, []byte("raw metric\n"), raw)
			if status == 200 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			plan.MaximumBytes = 3
			raw, err = readGoRuntime(t.Context(), client, plan)
			require.ErrorContains(t, err, "response budget")
			require.Len(t, raw, 4)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, err = readGoRuntime(ctx, client, plan)
			require.Error(t, err)
		})
	}
}

func TestGoRuntimeSamplingRequiresExplicitNumericEndpointAndBudget(t *testing.T) {
	t.Parallel()
	valid := GoRuntimeSampling{
		Address:       "127.0.0.1:1234",
		PeriodNS:      10,
		ReadTimeoutNS: 5,
		MaximumBytes:  100,
	}
	require.NoError(t, valid.Validate())
	for _, address := range []string{"localhost:1234", "0.0.0.0:1234", "[::]:1234", "127.0.0.1:0", "127.0.0.1", "http://127.0.0.1:1234"} {
		plan := valid
		plan.Address = address
		require.Error(t, plan.Validate())
	}
	for _, edit := range []func(*GoRuntimeSampling){func(p *GoRuntimeSampling) { p.PeriodNS = 0 }, func(p *GoRuntimeSampling) { p.ReadTimeoutNS = 11 }, func(p *GoRuntimeSampling) { p.MaximumBytes = 0 }} {
		plan := valid
		edit(&plan)
		require.Error(t, plan.Validate())
	}
}
