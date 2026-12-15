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

package testutil

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewHTTPClientSurvivesDefaultTransportIdleClose(t *testing.T) {
	// Not t.Parallel: closing an httptest.Server closes the idle connections
	// of the process-global http.DefaultTransport.

	var connections atomic.Int32
	target := httptest.NewUnstartedServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "ok")
		},
	))
	target.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	target.Start()
	t.Cleanup(target.Close)
	other := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(other.Close)

	client := NewHTTPClient(t)
	get := func() {
		idle := make(chan struct{}, 1)
		ctx := httptrace.WithClientTrace(
			t.Context(),
			&httptrace.ClientTrace{
				PutIdleConn: func(error) { idle <- struct{}{} },
			},
		)
		req, err := http.NewRequestWithContext(
			ctx, http.MethodGet, target.URL, nil,
		)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		RequireReceive(t, idle, AsyncWait, "connection returned to idle pool")
	}

	get()
	// Closes idle connections on http.DefaultTransport.
	other.Close()
	get()

	require.Equal(
		t,
		int32(1),
		connections.Load(),
		"closing an unrelated server must not close the client's idle connection",
	)
}
