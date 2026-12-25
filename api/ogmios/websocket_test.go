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
	"fmt"
	"net"
	"net/http"
	"os"
	"sync"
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
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
	defer cancel()
	requireClosed(t, ctx, entered)
	require.NoError(t, conn.Close())
	requireClosed(t, ctx, released)
}

// Ogmios answers a request it cannot route as soon as it reads it, so its
// reply comes before the reply to any request read after it, even while an
// earlier request is still running.
func TestUnroutedWebSocketRequestIsAnsweredInReadOrder(t *testing.T) {
	t.Parallel()
	for name, unrouted := range map[string]struct{ frame, reply string }{
		"malformed JSON": {
			`{not json`,
			`{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid ` +
				`request: must be a well-formed JSON object."},"id":null}`,
		},
		"JSON array": {
			`[{"jsonrpc":"2.0","method":"now","id":2}]`,
			`{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid ` +
				`request: must be a well-formed JSON object."},"id":null}`,
		},
		"JSON string": {
			`"hello"`,
			`{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid ` +
				`request: must be a well-formed JSON object."},"id":null}`,
		},
		// A served method on the held lane: queued, it would wait there.
		"invalid UTF-8": {
			"{\"jsonrpc\":\"2.0\",\"method\":\"hold\",\"id\":\"\xff\"}",
			`{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid ` +
				`request: must be a well-formed JSON object."},"id":null}`,
		},
		"unknown method": {
			`{"jsonrpc":"2.0","method":"nope","id":2}`,
			`{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid ` +
				`request: unknown method in 'method' (beware names are ` +
				`case-sensitive)."},"id":2}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			entered := make(chan struct{})
			_, url := startTestServer(t, func() session {
				return session{
					methods: map[string]rpcMethod{
						"hold": func(ctx context.Context, _ json.RawMessage) (any, *rpcError) {
							close(entered)
							select {
							case <-release:
							case <-ctx.Done():
							}
							return "held", nil
						},
						"now": func(context.Context, json.RawMessage) (any, *rpcError) {
							return "now", nil
						},
					},
					protocols: map[string]string{"now": "other"},
				}
			})
			conn := dialWebSocket(t, url)
			require.NoError(t, conn.WriteMessage(websocket.TextMessage,
				[]byte(`{"jsonrpc":"2.0","method":"hold","id":1}`)))
			testutil.RequireReceive(t, entered, testutil.AsyncWait,
				"hold is running")
			for _, frame := range []string{
				unrouted.frame,
				`{"jsonrpc":"2.0","method":"now","id":3}`,
			} {
				require.NoError(t, conn.WriteMessage(
					websocket.TextMessage, []byte(frame)))
			}
			requireResponse(t, conn, unrouted.reply)
			requireResponse(t, conn,
				`{"jsonrpc":"2.0","method":"now","result":"now","id":3}`)
			close(release)
			requireResponse(t, conn,
				`{"jsonrpc":"2.0","method":"hold","result":"held","id":1}`)
		})
	}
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
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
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
		websocket.PingMessage, nil, time.Time{},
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
		HandshakeTimeout: testutil.AsyncWait,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    roots,
		},
	}
	host := plugin.NewHost()
	require.NoError(t, RegisterProvider(host))
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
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
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(testutil.AsyncWait)))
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
	return startTestServerWithHeartbeat(t, newSession, nil)
}

func startTestServerWithHeartbeat(
	t *testing.T,
	newSession func() session,
	heartbeat <-chan time.Time,
) (*Server, string) {
	t.Helper()
	return startTestServerWithLimit(t, newSession, heartbeat, 0)
}

func startTestServerWithLimit(
	t *testing.T,
	newSession func() session,
	heartbeat <-chan time.Time,
	maxRequestBytes int64,
) (*Server, string) {
	t.Helper()
	return startTestServerWithQueue(
		t, newSession, heartbeat, maxRequestBytes, 0, 0,
	)
}

func startTestServerWithQueue(
	t *testing.T,
	newSession func() session,
	heartbeat <-chan time.Time,
	maxRequestBytes int64,
	maxQueuedRequests int,
	maxQueuedBytes int64,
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

		maxRequestBytes:   maxRequestBytes,
		maxQueuedRequests: maxQueuedRequests,
		maxQueuedBytes:    maxQueuedBytes,
	}
	require.NoError(t, server.Start(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
		defer cancel()
		require.NoError(t, server.Stop(ctx))
	})
	return server, "ws://" + address + "/"
}

func dialWebSocket(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	dialer := websocket.Dialer{
		HandshakeTimeout: testutil.AsyncWait,
		WriteBufferSize:  16,
	}
	conn, _, err := dialer.DialContext(t.Context(), url, http.Header{
		"Origin": {"https://wallet.example"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(testutil.AsyncWait)))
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

// heartbeatPeer is a client of a server whose pings are driven by beats.
type heartbeatPeer struct {
	conn     *websocket.Conn
	beats    chan time.Time
	released chan struct{}
	// pings is signalled after the client's ping handler has run, and pongs
	// for each pong the client receives.
	pings    chan struct{}
	pongs    chan struct{}
	messages chan []byte
}

// dialHeartbeatPeer dials a server whose pings come from the returned
// peer's beats. The client answers pings only when answer is set.
func dialHeartbeatPeer(t *testing.T, answer bool) *heartbeatPeer {
	t.Helper()
	p := &heartbeatPeer{
		beats:    make(chan time.Time),
		released: make(chan struct{}),
		pings:    make(chan struct{}),
		pongs:    make(chan struct{}),
		messages: make(chan []byte),
	}
	_, url := startTestServerWithHeartbeat(t, func() session {
		return session{release: func() { close(p.released) }}
	}, p.beats)
	p.conn = dialWebSocket(t, url)
	// The reader runs for the whole test, so it has no deadline.
	require.NoError(t, p.conn.SetReadDeadline(time.Time{}))
	signal := func(ch chan<- struct{}) {
		select {
		case ch <- struct{}{}:
		case <-t.Context().Done():
		}
	}
	p.conn.SetPingHandler(func(data string) error {
		var err error
		if answer {
			err = p.conn.WriteControl(
				websocket.PongMessage, []byte(data), time.Time{},
			)
		}
		signal(p.pings)
		return err
	})
	p.conn.SetPongHandler(func(string) error {
		signal(p.pongs)
		return nil
	})
	// Control frames are handled only while the client reads.
	go func() {
		for {
			_, body, err := p.conn.ReadMessage()
			if err != nil {
				return
			}
			select {
			case p.messages <- body:
			case <-t.Context().Done():
				return
			}
		}
	}()
	return p
}

// beat delivers one heartbeat tick. The channel is unbuffered, so the send
// returns only once the server's ping loop has taken the tick, and the loop
// handles ticks one at a time.
func (p *heartbeatPeer) beat(t *testing.T) {
	t.Helper()
	stuck := time.NewTimer(testutil.AsyncWait)
	defer stuck.Stop()
	select {
	case p.beats <- time.Time{}:
	case <-p.released:
		t.Fatal("live peer was dropped")
	case <-stuck.C:
		t.Fatal("ping loop never took the tick")
	}
}

// await waits for an event of the live connection, failing the test if the
// server releases the session first or the event never arrives.
func await[T any](t *testing.T, p *heartbeatPeer, ch <-chan T) T {
	t.Helper()
	stuck := time.NewTimer(testutil.AsyncWait)
	defer stuck.Stop()
	select {
	case v := <-ch:
		return v
	case <-p.released:
		t.Fatal("live peer was dropped")
	case <-stuck.C:
		t.Fatal("connection event never arrived")
	}
	var zero T
	return zero
}

func TestUnresponsiveWebSocketPeerIsDropped(t *testing.T) {
	t.Parallel()
	p := dialHeartbeatPeer(t, false)
	for range missedHeartbeats {
		p.beat(t)
		await(t, p, p.pings)
	}
	// The tick after missedHeartbeats unanswered pings drops the peer, and
	// the ping loop takes no tick after that one.
	p.beat(t)
	stuck := time.NewTimer(testutil.AsyncWait)
	defer stuck.Stop()
	select {
	case p.beats <- time.Time{}:
		t.Fatal("ping loop kept running after the peer was dropped")
	case <-p.released:
	case <-stuck.C:
		t.Fatal("unresponsive peer was never dropped")
	}
}

func TestResponsiveWebSocketPeerSurvivesHeartbeats(t *testing.T) {
	t.Parallel()
	p := dialHeartbeatPeer(t, true)
	// The client's ping follows its pong on the connection, and the server
	// reads frames in order on one goroutine, so the server's pong answering
	// it shows the client's pong was handled before the next tick. A ping
	// does not itself count as an answer.
	for range 3 * missedHeartbeats {
		p.beat(t)
		await(t, p, p.pings)
		require.NoError(t, p.conn.WriteControl(
			websocket.PingMessage, nil, time.Time{},
		))
		await(t, p, p.pongs)
	}
}

func TestRequestingWebSocketPeerSurvivesHeartbeats(t *testing.T) {
	t.Parallel()
	p := dialHeartbeatPeer(t, false)
	// The client never answers a ping, so only its requests show it is
	// alive. A request written after a ping arrived is read by the server
	// after it sent that ping.
	for id := 1; id <= 3*missedHeartbeats; id++ {
		p.beat(t)
		await(t, p, p.pings)
		require.NoError(t, p.conn.WriteMessage(
			websocket.TextMessage,
			fmt.Appendf(nil, `{"jsonrpc":"2.0","method":"unknown","id":%d}`, id),
		))
		require.Contains(
			t, string(await(t, p, p.messages)), fmt.Sprintf(`"id":%d`, id),
		)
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
		_, url := startTestServerWithLimit(t, newSession, nil, 0)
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
		_, url := startTestServerWithLimit(t, newSession, nil, limit)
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
		_, url := startTestServerWithLimit(t, newSession, nil, limit)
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
		_, url := startTestServerWithLimit(t, newSession, nil, DefaultMaxRequestBytes)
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
		_, url := startTestServerWithLimit(t, newSession, nil, DefaultMaxRequestBytes)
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

func TestWebSocketQueueLimit(t *testing.T) {
	t.Parallel()
	const prefix = `{"jsonrpc":"2.0","method":"test"}`
	// newServer starts a server whose "test" method blocks until release is
	// closed, so every request after the first waits in its lane's queue.
	newServer := func(
		t *testing.T, maxRequests int, maxBytes int64,
	) (url string, entered <-chan struct{}, release func()) {
		t.Helper()
		enteredCh := make(chan struct{}, 1)
		releaseCh := make(chan struct{})
		var once sync.Once
		release = func() { once.Do(func() { close(releaseCh) }) }
		t.Cleanup(release)
		newSession := func() session {
			return session{methods: map[string]rpcMethod{
				"test": func(ctx context.Context, _ json.RawMessage) (any, *rpcError) {
					select {
					case enteredCh <- struct{}{}:
					default:
					}
					select {
					case <-releaseCh:
					case <-ctx.Done():
					}
					return 1, nil
				},
			}}
		}
		_, url = startTestServerWithQueue(
			t, newSession, nil, 0, maxRequests, maxBytes,
		)
		return url, enteredCh, release
	}
	requireShed := func(t *testing.T, conn *websocket.Conn) {
		t.Helper()
		_, _, err := conn.ReadMessage()
		require.Error(t, err)
		closeErr, ok := errors.AsType[*websocket.CloseError](err)
		require.True(t, ok, "connection ended without a close frame: %v", err)
		require.Equal(t, websocket.ClosePolicyViolation, closeErr.Code)
	}

	t.Run("requests up to the count limit are all answered", func(t *testing.T) {
		t.Parallel()
		url, entered, release := newServer(t, 3, 0)
		conn := dialWebSocket(t, url)
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(prefix)))
		testutil.RequireReceive(t, entered, testutil.AsyncWait, "handler entered")
		for range 3 {
			require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(prefix)))
		}
		release()
		for range 4 {
			requireResponse(
				t, conn, `{"jsonrpc":"2.0","method":"test","result":1,"id":null}`,
			)
		}
	})

	t.Run("unset bounds queue every request", func(t *testing.T) {
		t.Parallel()
		const queued = 2000
		url, entered, release := newServer(t, 0, 0)
		conn := dialWebSocket(t, url)
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(prefix)))
		testutil.RequireReceive(t, entered, testutil.AsyncWait, "handler entered")
		for range queued {
			require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(prefix)))
		}
		release()
		for range queued + 1 {
			requireResponse(
				t, conn, `{"jsonrpc":"2.0","method":"test","result":1,"id":null}`,
			)
		}
	})

	t.Run("a request over the count limit closes the connection", func(t *testing.T) {
		t.Parallel()
		url, entered, _ := newServer(t, 3, 0)
		conn := dialWebSocket(t, url)
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(prefix)))
		testutil.RequireReceive(t, entered, testutil.AsyncWait, "handler entered")
		for range 4 {
			_ = conn.WriteMessage(websocket.TextMessage, []byte(prefix))
		}
		requireShed(t, conn)
	})

	t.Run("a request larger than the byte limit is held when none wait", func(t *testing.T) {
		t.Parallel()
		const large = `{"jsonrpc":"2.0","method":"test"        }`
		url, entered, release := newServer(t, 0, int64(len(large))-1)
		conn := dialWebSocket(t, url)
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(prefix)))
		testutil.RequireReceive(t, entered, testutil.AsyncWait, "handler entered")
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(large)))
		release()
		for range 2 {
			requireResponse(
				t, conn, `{"jsonrpc":"2.0","method":"test","result":1,"id":null}`,
			)
		}
	})

	t.Run("a request over the byte limit closes the connection", func(t *testing.T) {
		t.Parallel()
		url, entered, _ := newServer(t, 0, 3*int64(len(prefix)))
		conn := dialWebSocket(t, url)
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(prefix)))
		testutil.RequireReceive(t, entered, testutil.AsyncWait, "handler entered")
		for range 4 {
			_ = conn.WriteMessage(websocket.TextMessage, []byte(prefix))
		}
		requireShed(t, conn)
	})
}
