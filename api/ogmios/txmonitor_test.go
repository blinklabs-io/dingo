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
	"context"
	"encoding/hex"
	"encoding/json"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// changingMempool serves current as the mempool's contents. An await returns
// the next snapshot sent on changes.
type changingMempool struct {
	mu      sync.Mutex
	current MempoolSnapshot
	awaited []MempoolSnapshot
	changes chan MempoolSnapshot
}

func (m *changingMempool) MempoolSnapshot(
	context.Context,
) (MempoolSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current, nil
}

func (m *changingMempool) AwaitMempoolChange(
	ctx context.Context,
	held MempoolSnapshot,
) (MempoolSnapshot, error) {
	m.mu.Lock()
	m.awaited = append(m.awaited, held)
	m.mu.Unlock()
	select {
	case next := <-m.changes:
		return next, nil
	case <-ctx.Done():
		return MempoolSnapshot{}, ctx.Err()
	}
}

func (m *changingMempool) set(snapshot MempoolSnapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.current = snapshot
}

func pendingTx(id byte, size int) MempoolTransaction {
	return MempoolTransaction{
		ID:   strings.Repeat(hex.EncodeToString([]byte{id}), 32),
		CBOR: make([]byte, size),
	}
}

// monitorSession is one connection's session over source.
type monitorSession struct {
	t       *testing.T
	session session
}

func newMonitorSession(t *testing.T, source MempoolMonitor) monitorSession {
	return monitorSession{t, newSessionFactory(&txSubmission{}, source, nil, nil, nil)()}
}

func (s monitorSession) call(method, params string) string {
	s.t.Helper()
	body := `{"jsonrpc":"2.0","method":"` + method + `"`
	if params != "" {
		body += `,"params":` + params
	}
	wire, _ := s.session.dispatch(s.t.Context(), []byte(body+`,"id":1}`))
	return string(wire)
}

func (s monitorSession) requireResult(method, params, result string) {
	s.t.Helper()
	requireExactJSON(
		s.t,
		`{"jsonrpc":"2.0","method":"`+method+`","result":`+result+`,"id":1}`,
		s.call(method, params),
	)
}

func (s monitorSession) requireError(method, params, fault string) {
	s.t.Helper()
	requireExactJSON(
		s.t,
		`{"jsonrpc":"2.0","method":"`+method+`","error":`+fault+`,"id":1}`,
		s.call(method, params),
	)
}

// requireExactJSON is require.JSONEq without its float64 decoding, which
// cannot tell lovelace or counters apart above 2^53.
func requireExactJSON(t *testing.T, expected, actual string) {
	t.Helper()
	decode := func(text string) any {
		decoder := json.NewDecoder(strings.NewReader(text))
		decoder.UseNumber()
		var value any
		require.NoError(t, decoder.Decode(&value), text)
		return value
	}
	require.Equal(t, decode(expected), decode(actual))
}

const mustAcquireFirst = `{"code":4000,"message":"You must acquire a ` +
	`mempool snapshot prior to accessing it."}`

func TestTxMonitorRequiresAcquiredSnapshot(t *testing.T) {
	t.Parallel()
	s := newMonitorSession(t, &changingMempool{})
	s.requireError("nextTransaction", `{}`, mustAcquireFirst)
	s.requireError(
		"hasTransaction",
		`{"id":"`+pendingTx(1, 0).ID+`"}`,
		mustAcquireFirst,
	)
	s.requireError("sizeOfMempool", "", mustAcquireFirst)
	s.requireError("releaseMempool", "", mustAcquireFirst)
}

func TestTxMonitorServesTheAcquiredSnapshot(t *testing.T) {
	t.Parallel()
	first, second, later := pendingTx(1, 100), pendingTx(2, 250), pendingTx(3, 7)
	source := &changingMempool{current: MempoolSnapshot{
		Slot:          42,
		CapacityBytes: 4096,
		Transactions:  []MempoolTransaction{first, second},
	}}
	s := newMonitorSession(t, source)
	s.requireResult("acquireMempool", "", `{"acquired":"mempool","slot":42}`)

	// The held view stays fixed while the mempool moves on.
	source.set(MempoolSnapshot{
		Slot:          43,
		CapacityBytes: 4096,
		Transactions:  []MempoolTransaction{later},
	})
	s.requireResult(
		"hasTransaction", `{"id":"`+second.ID+`"}`, "true",
	)
	s.requireResult(
		"hasTransaction", `{"id":"`+strings.ToUpper(first.ID)+`"}`, "true",
	)
	s.requireResult("hasTransaction", `{"id":"`+later.ID+`"}`, "false")
	s.requireResult(
		"sizeOfMempool",
		"",
		`{"maxCapacity":{"bytes":4096},"currentSize":{"bytes":350},`+
			`"transactions":{"count":2}}`,
	)
	s.requireResult(
		"nextTransaction", `{}`, `{"transaction":{"id":"`+first.ID+`"}}`,
	)
	s.requireResult(
		"nextTransaction",
		`{"fields":null}`,
		`{"transaction":{"id":"`+second.ID+`"}}`,
	)
	s.requireResult("nextTransaction", `{}`, `{"transaction":null}`)
	s.requireResult("nextTransaction", `{}`, `{"transaction":null}`)

	s.requireResult("releaseMempool", "", `{"released":"mempool"}`)
	s.requireError("nextTransaction", `{}`, mustAcquireFirst)
	s.requireError("releaseMempool", "", mustAcquireFirst)
}

func TestTxMonitorReacquireWaitsForAChange(t *testing.T) {
	t.Parallel()
	held := MempoolSnapshot{
		Slot:         10,
		Transactions: []MempoolTransaction{pendingTx(1, 1)},
	}
	changed := MempoolSnapshot{
		Slot:         11,
		Transactions: []MempoolTransaction{pendingTx(2, 1)},
	}
	source := &changingMempool{
		current: held,
		changes: make(chan MempoolSnapshot, 1),
	}
	s := newMonitorSession(t, source)
	s.requireResult("acquireMempool", "", `{"acquired":"mempool","slot":10}`)
	s.requireResult(
		"nextTransaction",
		`{}`,
		`{"transaction":{"id":"`+held.Transactions[0].ID+`"}}`,
	)

	reply := make(chan string, 1)
	go func() { reply <- s.call("acquireMempool", "") }()
	testutil.RequireNoReceive(
		t, reply, 100*time.Millisecond, "an acquire with no change",
	)
	source.changes <- changed
	require.JSONEq(
		t,
		`{"jsonrpc":"2.0","method":"acquireMempool",`+
			`"result":{"acquired":"mempool","slot":11},"id":1}`,
		testutil.RequireReceive(
			t, reply, testutil.AsyncWait, "the acquire after a change",
		),
	)
	require.Equal(t, []MempoolSnapshot{held}, source.awaited)
	// A new snapshot starts from its first transaction.
	s.requireResult(
		"nextTransaction",
		`{}`,
		`{"transaction":{"id":"`+changed.Transactions[0].ID+`"}}`,
	)

	// After a release the next acquire takes the current contents at once.
	s.requireResult("releaseMempool", "", `{"released":"mempool"}`)
	s.requireResult("acquireMempool", "", `{"acquired":"mempool","slot":10}`)
	require.Len(t, source.awaited, 1)
}

func TestTxMonitorSessionsHoldSeparateSnapshots(t *testing.T) {
	t.Parallel()
	tx := pendingTx(1, 1)
	source := &changingMempool{current: MempoolSnapshot{
		Slot:         5,
		Transactions: []MempoolTransaction{tx},
	}}
	factory := newSessionFactory(&txSubmission{}, source, nil, nil, nil)
	first := monitorSession{t, factory()}
	second := monitorSession{t, factory()}

	first.requireResult("acquireMempool", "", `{"acquired":"mempool","slot":5}`)
	second.requireError("nextTransaction", `{}`, mustAcquireFirst)
	second.requireResult("acquireMempool", "", `{"acquired":"mempool","slot":5}`)
	first.requireResult(
		"nextTransaction", `{}`, `{"transaction":{"id":"`+tx.ID+`"}}`,
	)
	second.requireResult(
		"nextTransaction", `{}`, `{"transaction":{"id":"`+tx.ID+`"}}`,
	)

	// Ending one connection leaves the other's snapshot in place.
	first.session.release()
	first.requireError("sizeOfMempool", "", mustAcquireFirst)
	second.requireResult(
		"sizeOfMempool",
		"",
		`{"maxCapacity":{"bytes":0},"currentSize":{"bytes":1},`+
			`"transactions":{"count":1}}`,
	)
}

// The expected messages are Ogmios v7.0.0's replies to the same requests. It
// answers a request whose params fail to decode as unmatched, so the reply
// names no method.
func TestTxMonitorRejectsMalformedParams(t *testing.T) {
	t.Parallel()
	s := newMonitorSession(t, &changingMempool{})
	for _, tc := range []struct {
		method, params, detail string
	}{
		{"nextTransaction", "", `field "params" not found`},
		{
			"nextTransaction", `[]`,
			"Error in $.params: parsing KeyMap failed, expected Object, " +
				"but encountered Array",
		},
		{
			"nextTransaction", `null`,
			"Error in $.params: parsing KeyMap failed, expected Object, " +
				"but encountered Null",
		},
		{
			"nextTransaction", `{"fields":"ALL"}`,
			"Invalid argument to 'fields'. Expected 'all'",
		},
		{
			"nextTransaction", `{"fields":1}`,
			"parsing NextTransactionFields failed, expected String, " +
				"but encountered Number",
		},
		{"hasTransaction", "", `field "params" not found`},
		{"hasTransaction", `{}`, `field "id" not found`},
		{"hasTransaction", `{"id":null}`, `field "id" not found`},
		{
			"hasTransaction", `{"id":true}`,
			"parsing hash failed, expected String, but encountered Boolean",
		},
		{"hasTransaction", `{"id":"zz"}`, "Hashes are expected in hex encoding"},
		{
			"hasTransaction", `{"id":"` + strings.Repeat("0", 63) + `"}`,
			"Hashes are expected in hex encoding",
		},
		{"hasTransaction", `{"id":""}`, "Hash is the wrong length"},
		{
			"hasTransaction", `{"id":"` + strings.Repeat("ab", 33) + `"}`,
			"Hash is the wrong length",
		},
	} {
		require.JSONEq(
			t,
			`{"jsonrpc":"2.0","error":{"code":-32600,"message":`+
				mustJSON(t, "Invalid request: "+tc.detail+".")+`},"id":1}`,
			s.call(tc.method, tc.params),
			"%s %s", tc.method, tc.params,
		)
	}
}

func TestTxMonitorRejectsSizeBeyondProtocolRange(t *testing.T) {
	t.Parallel()
	s := newMonitorSession(t, &changingMempool{current: MempoolSnapshot{
		CapacityBytes: math.MaxUint32 + 1,
	}})
	s.requireResult("acquireMempool", "", `{"acquired":"mempool","slot":0}`)
	var reply struct {
		Error rpcError `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(s.call("sizeOfMempool", "")), &reply))
	require.Equal(t, -32603, reply.Error.Code)
}

func TestTxMonitorEncodesWholeTransactions(t *testing.T) {
	t.Parallel()
	txCbor, err := hex.DecodeString(testTxHex)
	require.NoError(t, err)
	tx, txType, _, err := decodeTransaction(txCbor)
	require.NoError(t, err)
	want, err := encodeTransaction(tx)
	require.NoError(t, err)
	source := &changingMempool{current: MempoolSnapshot{
		Slot: 1,
		Transactions: []MempoolTransaction{{
			ID:   tx.Hash().String(),
			Type: txType,
			CBOR: txCbor,
		}},
	}}
	s := newMonitorSession(t, source)
	s.requireResult("acquireMempool", "", `{"acquired":"mempool","slot":1}`)
	s.requireResult(
		"nextTransaction",
		`{"fields":"all"}`,
		`{"transaction":`+mustJSON(t, want)+`}`,
	)
	s.requireResult("nextTransaction", `{"fields":"all"}`, `{"transaction":null}`)
}

func TestTxMonitorUndecodableTransactionKeepsItsPlace(t *testing.T) {
	t.Parallel()
	broken := pendingTx(9, 3)
	s := newMonitorSession(t, &changingMempool{current: MempoolSnapshot{
		Transactions: []MempoolTransaction{broken},
	}})
	s.requireResult("acquireMempool", "", `{"acquired":"mempool","slot":0}`)
	var reply struct {
		Error rpcError `json:"error"`
	}
	require.NoError(t, json.Unmarshal(
		[]byte(s.call("nextTransaction", `{"fields":"all"}`)), &reply,
	))
	require.Equal(t, -32603, reply.Error.Code)
	s.requireResult(
		"nextTransaction", `{}`, `{"transaction":{"id":"`+broken.ID+`"}}`,
	)
}

// TestWebSocketWaitingProtocolLeavesOthersServed parks a request in one
// protocol until a request in another arrives on the same connection, as an
// acquireMempool waiting for the submission it is about to observe does.
func TestWebSocketWaitingProtocolLeavesOthersServed(t *testing.T) {
	t.Parallel()
	_, url := startTestServer(t, func() session {
		signalled := make(chan struct{})
		return session{
			methods: map[string]rpcMethod{
				"wait": func(ctx context.Context, _ json.RawMessage) (any, *rpcError) {
					select {
					case <-signalled:
						return "woken", nil
					case <-ctx.Done():
						return nil, nil
					}
				},
				"signal": func(context.Context, json.RawMessage) (any, *rpcError) {
					close(signalled)
					return "sent", nil
				},
			},
			protocols: map[string]string{"wait": "a", "signal": "b"},
		}
	})
	conn := dialWebSocket(t, url)
	for _, request := range []string{
		`{"jsonrpc":"2.0","method":"wait","id":1}`,
		`{"jsonrpc":"2.0","method":"signal","id":2}`,
	} {
		require.NoError(
			t,
			conn.WriteMessage(websocket.TextMessage, []byte(request)),
		)
	}
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(testutil.AsyncWait)))
	// Waking the first request races with answering the second, so the two
	// replies arrive in either order.
	replies := map[string]string{}
	for range 2 {
		_, body, err := conn.ReadMessage()
		require.NoError(t, err)
		var reply struct {
			Method string `json:"method"`
		}
		require.NoError(t, json.Unmarshal(body, &reply))
		replies[reply.Method] = string(body)
	}
	require.JSONEq(
		t,
		`{"jsonrpc":"2.0","method":"signal","result":"sent","id":2}`,
		replies["signal"],
	)
	require.JSONEq(
		t,
		`{"jsonrpc":"2.0","method":"wait","result":"woken","id":1}`,
		replies["wait"],
	)
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	wire, err := json.Marshal(value)
	require.NoError(t, err)
	return string(wire)
}

func TestRequestMethodReadsTheExactMethodKey(t *testing.T) {
	t.Parallel()
	require.Equal(t, "releaseMempool", requestMethod(
		[]byte(`{"method":"releaseMempool"}`),
	))
	// dispatch runs the exact "method" key, so a differently-cased key must
	// not pick the method that routes the request.
	require.Equal(t, "releaseMempool", requestMethod(
		[]byte(`{"method":"releaseMempool","METHOD":"submitTransaction"}`),
	))
	require.Empty(t, requestMethod([]byte(`{"METHOD":"releaseMempool"}`)))
	require.Empty(t, requestMethod([]byte(`[`)))
}
