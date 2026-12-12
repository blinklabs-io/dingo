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

package ogmios

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/apilistener"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

func TestWebSocketPreservesMessagesAndSessionState(t *testing.T) {
	t.Parallel()
	_, url := startTestServer(t, func() session {
		count := 0
		return session{methods: map[string]rpcMethod{
			"count": func(context.Context, json.RawMessage) (any, *rpcError) {
				count++
				return count, nil
			},
		}}
	})
	first := dialWebSocket(t, url)
	second := dialWebSocket(t, url)

	// The small client buffer makes this request span multiple frames.
	writer, err := first.NextWriter(websocket.TextMessage)
	require.NoError(t, err)
	id := `"first-connection-request-with-a-fragmented-message"`
	_, err = writer.Write(
		[]byte(`{"jsonrpc":"2.0","method":"count","id":` + id + `}`),
	)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	requireResponse(
		t,
		first,
		`{"jsonrpc":"2.0","method":"count","result":1,"id":`+id+`}`,
	)

	for _, conn := range []*websocket.Conn{first, second} {
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(
			`{"jsonrpc":"2.0","method":"count"}`,
		)))
	}
	requireResponse(
		t,
		first,
		`{"jsonrpc":"2.0","method":"count","result":2,"id":null}`,
	)
	requireResponse(
		t,
		second,
		`{"jsonrpc":"2.0","method":"count","result":1,"id":null}`,
	)
}

func TestDisconnectReleasesInFlightWebSocketSession(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	released := make(chan struct{})
	_, url := startTestServer(t, func() session {
		return session{
			methods: map[string]rpcMethod{
				"wait": func(ctx context.Context, _ json.RawMessage) (any, *rpcError) {
					close(entered)
					<-ctx.Done()
					return nil, nil
				},
			},
			release: func() { close(released) },
		}
	})
	conn := dialWebSocket(t, url)
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(
		`{"jsonrpc":"2.0","method":"wait","id":42}`,
	)))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	requireClosed(t, ctx, entered)
	require.NoError(t, conn.Close())
	requireClosed(t, ctx, released)
}

func TestPipelinedRequestsCancelOnShutdown(t *testing.T) {
	t.Parallel()
	releaseFirst := make(chan struct{})
	stateReleased := make(chan struct{})
	entered := make(chan string, 3)
	server, url := startTestServer(t, func() session {
		return session{
			methods: map[string]rpcMethod{
				"test": func(ctx context.Context, params json.RawMessage) (any, *rpcError) {
					entered <- string(params)
					if string(params) == "1" {
						select {
						case <-releaseFirst:
						case <-ctx.Done():
						}
					} else {
						<-ctx.Done()
					}
					return params, nil
				},
			},
			release: func() { close(stateReleased) },
		}
	})
	conn := dialWebSocket(t, url)
	for _, request := range []string{
		`{"jsonrpc":"2.0","method":"test","params":1,"id":1}`,
		`{"jsonrpc":"2.0","method":"test","params":2,"id":2}`,
		`{"jsonrpc":"2.0","method":"test","params":3,"id":3}`,
	} {
		require.NoError(
			t,
			conn.WriteMessage(websocket.TextMessage, []byte(request)),
		)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	requireEntry := func(want string) {
		t.Helper()
		select {
		case got := <-entered:
			require.Equal(t, want, got)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	requireEntry("1")

	// The pong confirms the reader has received the pipelined requests even
	// though the first method has yet to finish.
	pong := make(chan struct{})
	conn.SetPongHandler(func(string) error {
		close(pong)
		return nil
	})
	require.NoError(t, conn.WriteControl(
		websocket.PingMessage, nil, time.Now().Add(time.Second),
	))
	type readResult struct {
		messageType int
		body        []byte
		err         error
	}
	first := make(chan readResult, 1)
	go func() {
		messageType, body, err := conn.ReadMessage()
		first <- readResult{messageType, body, err}
	}()
	requireClosed(t, ctx, pong)
	require.Empty(t, entered)
	close(releaseFirst)
	select {
	case got := <-first:
		require.NoError(t, got.err)
		require.Equal(t, websocket.TextMessage, got.messageType)
		require.JSONEq(
			t, `{"jsonrpc":"2.0","method":"test","result":1,"id":1}`,
			string(got.body),
		)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireEntry("2")
	require.NoError(t, server.Stop(ctx))
	requireClosed(t, ctx, stateReleased)
	require.Empty(t, entered, "queued request must be discarded")
	_, _, err := conn.ReadMessage()
	require.Error(t, err, "shutdown must close the socket")
	if netErr, ok := errors.AsType[net.Error](err); ok {
		require.False(t, netErr.Timeout())
	}
}

func TestProviderRestartsTLSListenerOnSamePort(t *testing.T) {
	// Not t.Parallel: it binds again the port it just released, which another
	// test's listener on port 0 could take in between.
	certPath, keyPath := testutil.GenerateTestTLSCertKey(t)
	cert, err := os.ReadFile(certPath)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(cert))
	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    roots,
		},
	}
	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	address := "127.0.0.1:0"
	for range 2 {
		require.NoError(t, plugin.ResolveProvider(
			ctx, host, plugin.CapabilityAPIOgmios, "builtin",
			map[string]any{"tls": map[string]any{
				"mode": "server", "certFilePath": certPath, "keyFilePath": keyPath,
			}},
			ProviderDependencies{
				Host: "127.0.0.1",
				Listen: func(network, _ string) (net.Listener, error) {
					ln, err := net.Listen(network, address)
					if err == nil {
						address = ln.Addr().String()
					}
					return ln, err
				},
			},
		))
		conn, _, err := dialer.DialContext(ctx, "wss://"+address+"/", nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(
			`{"jsonrpc":"2.0","method":"unknown","id":1}`,
		)))
		requireResponse(
			t,
			conn,
			`{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: unknown method in 'method' (beware names are case-sensitive)."},"id":1}`,
		)
		require.NoError(t, host.StopCapability(ctx, plugin.CapabilityAPIOgmios))
		_, _, err = conn.ReadMessage()
		require.Error(t, err)
	}
}

func startTestServer(
	t *testing.T,
	newSession func() session,
) (*Server, string) {
	t.Helper()
	return startTestServerWithHeartbeat(t, newSession, 0)
}

func startTestServerWithHeartbeat(
	t *testing.T,
	newSession func() session,
	heartbeat time.Duration,
) (*Server, string) {
	t.Helper()
	return startTestServerWithLimit(t, newSession, heartbeat, 0)
}

func startTestServerWithLimit(
	t *testing.T,
	newSession func() session,
	heartbeat time.Duration,
	maxRequestBytes int64,
) (*Server, string) {
	t.Helper()
	var address string
	listener := apilistener.NewWithListenerFactory(
		"Ogmios API", nil, func(network, addr string) (net.Listener, error) {
			ln, err := net.Listen(network, addr)
			if err == nil {
				address = ln.Addr().String()
			}
			return ln, err
		},
	)
	server := &Server{
		listener:   listener,
		address:    "127.0.0.1:0",
		origins:    []string{"*"},
		newSession: newSession,
		heartbeat:  heartbeat,

		maxRequestBytes: maxRequestBytes,
	}
	require.NoError(t, server.Start(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, server.Stop(ctx))
	})
	return server, "ws://" + address + "/"
}

func dialWebSocket(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		WriteBufferSize:  16,
	}
	conn, _, err := dialer.DialContext(t.Context(), url, http.Header{
		"Origin": {"https://wallet.example"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	return conn
}

func requireResponse(t *testing.T, conn *websocket.Conn, want string) {
	t.Helper()
	messageType, body, err := conn.ReadMessage()
	require.NoError(t, err)
	require.Equal(t, websocket.TextMessage, messageType)
	require.JSONEq(t, want, string(body))
}

func requireClosed(t *testing.T, ctx context.Context, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestUnresponsiveWebSocketPeerIsDropped(t *testing.T) {
	t.Parallel()
	released := make(chan struct{})
	_, url := startTestServerWithHeartbeat(t, func() session {
		return session{release: func() { close(released) }}
	}, 50*time.Millisecond)
	// The client never reads, so it never answers pings.
	dialWebSocket(t, url)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	requireClosed(t, ctx, released)
}

func TestResponsiveWebSocketPeerSurvivesHeartbeats(t *testing.T) {
	t.Parallel()
	released := make(chan struct{})
	_, url := startTestServerWithHeartbeat(t, func() session {
		return session{release: func() { close(released) }}
	}, 50*time.Millisecond)
	conn := dialWebSocket(t, url)
	// Reading lets the client answer each ping with a pong.
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(600*time.Millisecond)))
	_, _, err := conn.ReadMessage()
	require.Error(t, err)
	select {
	case <-released:
		t.Fatal("responsive peer was dropped")
	default:
	}
}

func TestWebSocketMessageLimit(t *testing.T) {
	t.Parallel()
	const limit = 1024
	newSession := func() session {
		return session{methods: map[string]rpcMethod{
			"test": func(context.Context, json.RawMessage) (any, *rpcError) {
				return 1, nil
			},
		}}
	}
	// A JSON-RPC request padded with whitespace to the requested size.
	request := func(size int) []byte {
		prefix := `{"jsonrpc":"2.0","method":"test"}`
		return append([]byte(prefix), bytes.Repeat([]byte(" "), size-len(prefix))...)
	}

	t.Run("unset admits a large message", func(t *testing.T) {
		t.Parallel()
		_, url := startTestServerWithLimit(t, newSession, 0, 0)
		conn := dialWebSocket(t, url)
		require.NoError(t, conn.WriteMessage(
			websocket.TextMessage, request(8*limit),
		))
		requireResponse(
			t, conn, `{"jsonrpc":"2.0","method":"test","result":1,"id":null}`,
		)
	})

	t.Run("message at the limit is served", func(t *testing.T) {
		t.Parallel()
		_, url := startTestServerWithLimit(t, newSession, 0, limit)
		conn := dialWebSocket(t, url)
		require.NoError(t, conn.WriteMessage(
			websocket.TextMessage, request(limit),
		))
		requireResponse(
			t, conn, `{"jsonrpc":"2.0","method":"test","result":1,"id":null}`,
		)
	})

	t.Run("message over the limit closes the connection", func(t *testing.T) {
		t.Parallel()
		_, url := startTestServerWithLimit(t, newSession, 0, limit)
		conn := dialWebSocket(t, url)
		_ = conn.WriteMessage(websocket.TextMessage, request(limit+1))
		_, _, err := conn.ReadMessage()
		require.Error(t, err)
		if netErr, ok := errors.AsType[net.Error](err); ok {
			require.False(t, netErr.Timeout(), "connection stayed open: %v", err)
		}
		if closeErr, ok := errors.AsType[*websocket.CloseError](err); ok {
			require.Equal(t, websocket.CloseMessageTooBig, closeErr.Code)
		}
	})
}

// dialLargeWebSocket is dialWebSocket with the default write buffer, so a
// message of megabytes is not written 16 bytes at a time.
func dialLargeWebSocket(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	conn, _, err := dialer.DialContext(t.Context(), url, http.Header{
		"Origin": {"https://wallet.example"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(30*time.Second)))
	return conn
}

func TestWebSocketDefaultMessageLimit(t *testing.T) {
	t.Parallel()
	newSession := func() session {
		return session{methods: map[string]rpcMethod{
			"test": func(context.Context, json.RawMessage) (any, *rpcError) {
				return 1, nil
			},
		}}
	}
	// A JSON-RPC request padded with whitespace to the requested size.
	request := func(size int) []byte {
		prefix := `{"jsonrpc":"2.0","method":"test"}`
		return append([]byte(prefix), bytes.Repeat([]byte(" "), size-len(prefix))...)
	}

	t.Run("legitimate request is served", func(t *testing.T) {
		t.Parallel()
		_, url := startTestServerWithLimit(t, newSession, 0, DefaultMaxRequestBytes)
		conn := dialLargeWebSocket(t, url)
		require.NoError(t, conn.WriteMessage(
			websocket.TextMessage, request(legitimateRequestBytes(t)),
		))
		requireResponse(
			t, conn, `{"jsonrpc":"2.0","method":"test","result":1,"id":null}`,
		)
	})
	t.Run("one byte over the default closes the connection", func(t *testing.T) {
		t.Parallel()
		_, url := startTestServerWithLimit(t, newSession, 0, DefaultMaxRequestBytes)
		conn := dialLargeWebSocket(t, url)
		_ = conn.WriteMessage(
			websocket.TextMessage, request(int(DefaultMaxRequestBytes)+1),
		)
		_, _, err := conn.ReadMessage()
		require.Error(t, err)
		if closeErr, ok := errors.AsType[*websocket.CloseError](err); ok {
			require.Equal(t, websocket.CloseMessageTooBig, closeErr.Code)
		}
	})
}
