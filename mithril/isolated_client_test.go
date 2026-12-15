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

package mithril

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// An unrelated httptest.Server closing runs CloseIdleConnections on
// http.DefaultTransport. A client built by newIsolatedTestClient must keep
// its pooled connection across that, so another parallel test closing a
// server cannot break its requests.
func TestIsolatedTestClientIgnoresDefaultTransportClose(t *testing.T) {
	t.Parallel()
	requireKeepsConnAcrossUnrelatedServerClose(t, func(string) *http.Client {
		return newIsolatedTestClient(t)
	})
}

// The plain-HTTP escape hatch is what every test aggregator client uses, so
// its client must not send through http.DefaultTransport either.
func TestInsecureClientIgnoresDefaultTransportClose(t *testing.T) {
	t.Parallel()
	requireKeepsConnAcrossUnrelatedServerClose(t, func(url string) *http.Client {
		c := NewClient(url, WithAllowInsecureHTTP())
		client, err := secureMithrilHTTPClient(c.httpClient, true)
		require.NoError(t, err)
		t.Cleanup(client.CloseIdleConnections)
		return client
	})
}

// A process that replaces http.DefaultTransport with a RoundTripper that is
// not an *http.Transport must still get a plain-HTTP client that does not
// send through it: a nil Transport would fall back to the replacement.
func TestInsecureClientOwnsTransportWhenDefaultIsReplaced(t *testing.T) {
	// Not t.Parallel: replaces the process-global http.DefaultTransport.
	original := http.DefaultTransport
	http.DefaultTransport = roundTripperFunc(
		func(*http.Request) (*http.Response, error) {
			return nil, errors.New("sent through the replaced default")
		},
	)
	t.Cleanup(func() { http.DefaultTransport = original })

	client := newMithrilHTTPClient(0, true)

	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok, "client transport is %T, want *http.Transport",
		client.Transport)
	require.NotNil(t, transport)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func requireKeepsConnAcrossUnrelatedServerClose(
	t *testing.T,
	newClient func(url string) *http.Client,
) {
	t.Helper()
	var conns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ok"))
		},
	))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	client := newClient(srv.URL)
	pooled := make(chan error, 1)
	trace := &httptrace.ClientTrace{
		PutIdleConn: func(err error) { pooled <- err },
	}
	do := func(ctx context.Context) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}

	// The transport pools the connection before the body reader sees EOF,
	// so the hook has run by the time do returns.
	do(httptrace.WithClientTrace(t.Context(), trace))
	require.NoError(t, <-pooled, "the first connection was not pooled")

	other := httptest.NewServer(http.NotFoundHandler())
	other.Close()

	do(t.Context())
	require.EqualValues(t, 1, conns.Load(),
		"closing an unrelated server dropped the client's pooled connection")
}
