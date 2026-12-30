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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	"github.com/gorilla/websocket"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

type fakeCursor struct {
	events  chan ChainEvent
	done    chan struct{}
	once    sync.Once
	mu      sync.Mutex
	closed  bool
	waiting int
}

func (c *fakeCursor) Next(ctx context.Context) (ChainEvent, error) {
	c.mu.Lock()
	c.waiting++
	c.mu.Unlock()
	select {
	case event := <-c.events:
		return event, nil
	case <-c.done:
		return ChainEvent{}, errors.New("cursor closed")
	case <-ctx.Done():
		return ChainEvent{}, ctx.Err()
	}
}

// Close unblocks a pending Next, as ChainCursor requires.
func (c *fakeCursor) Close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.once.Do(func() { close(c.done) })
}

// hasWaited reports whether Next has been called, so a request is known to
// have reached the cursor.
func (c *fakeCursor) hasWaited() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.waiting > 0
}

func (c *fakeCursor) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// fakeChain finds an intersection only for the points in known.
type fakeChain struct {
	mu      sync.Mutex
	tip     ChainTip
	known   map[ChainPoint]struct{}
	cursors []*fakeCursor
	asked   [][]ChainPoint
	origins int
	// prefill is queued on every cursor the source hands out.
	prefill []ChainEvent
}

func (f *fakeChain) newCursor() *fakeCursor {
	cursor := &fakeCursor{
		events: make(chan ChainEvent, 8),
		done:   make(chan struct{}),
	}
	for _, event := range f.prefill {
		cursor.events <- event
	}
	f.cursors = append(f.cursors, cursor)
	return cursor
}

func (f *fakeChain) Tip(context.Context) ChainTip {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tip
}

func (f *fakeChain) Intersect(
	_ context.Context,
	points []ChainPoint,
) (ChainCursor, ChainPoint, ChainTip, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.asked = append(f.asked, points)
	for _, point := range points {
		if _, ok := f.known[point]; ok {
			return f.newCursor(), point, f.tip, nil
		}
	}
	return nil, ChainPoint{}, f.tip, ErrNoIntersection
}

func (f *fakeChain) FromOrigin(context.Context) (ChainCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.origins++
	return f.newCursor(), nil
}

const (
	hashA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	hashB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func newChainSession(t *testing.T, source ChainSource) monitorSession {
	t.Helper()
	return monitorSession{t, newSessionFactory(&txSubmission{}, nil, source, nil, nil)()}
}

func TestChainSyncFindIntersectionThenRollsBackToIt(t *testing.T) {
	t.Parallel()
	known := ChainPoint{Slot: 7, ID: hashA}
	source := &fakeChain{
		tip:   ChainTip{Slot: 9, ID: hashB, Height: 4},
		known: map[ChainPoint]struct{}{known: {}},
	}
	s := newChainSession(t, source)

	s.requireResult(
		"findIntersection",
		`{"points":["origin",{"slot":7,"id":"`+hashA+`"}]}`,
		`{"intersection":{"slot":7,"id":"`+hashA+`"},`+
			`"tip":{"slot":9,"id":"`+hashB+`","height":4}}`,
	)
	require.Equal(
		t,
		[]ChainPoint{{Origin: true}, known},
		source.asked[0],
		"the points are offered in the client's order",
	)

	// The first request after an intersection reports the intersection
	// itself, without consuming the cursor's events.
	source.cursors[0].events <- ChainEvent{
		RollBackTo: ChainPoint{Slot: 5, ID: hashA},
		Tip:        ChainTip{Slot: 9, ID: hashB, Height: 4},
	}
	s.requireResult(
		"nextBlock",
		"",
		`{"direction":"backward","point":{"slot":7,"id":"`+hashA+`"},`+
			`"tip":{"slot":9,"id":"`+hashB+`","height":4}}`,
	)
	s.requireResult(
		"nextBlock",
		"",
		`{"direction":"backward","point":{"slot":5,"id":"`+hashA+`"},`+
			`"tip":{"slot":9,"id":"`+hashB+`","height":4}}`,
	)
}

func TestChainSyncOriginIntersectionAndTip(t *testing.T) {
	t.Parallel()
	source := &fakeChain{
		tip:   ChainTip{Origin: true},
		known: map[ChainPoint]struct{}{{Origin: true}: {}},
	}
	s := newChainSession(t, source)
	s.requireResult(
		"findIntersection",
		`{"points":["origin"]}`,
		`{"intersection":"origin","tip":"origin"}`,
	)
	s.requireResult(
		"nextBlock",
		"",
		`{"direction":"backward","point":"origin","tip":"origin"}`,
	)
}

func TestChainSyncIntersectionNotFound(t *testing.T) {
	t.Parallel()
	source := &fakeChain{tip: ChainTip{Slot: 9, ID: hashB, Height: 4}}
	s := newChainSession(t, source)
	notFound := `{"code":1000,"message":"No intersection found.",` +
		`"data":{"tip":{"slot":9,"id":"` + hashB + `","height":4}}}`
	s.requireError(
		"findIntersection",
		`{"points":[{"slot":7,"id":"`+hashA+`"}]}`,
		notFound,
	)
	s.requireError("findIntersection", `{"points":[]}`, notFound)
	require.Empty(t, source.cursors, "no cursor without an intersection")
}

func TestChainSyncWithoutIntersectionStartsAtOrigin(t *testing.T) {
	t.Parallel()
	source := &fakeChain{tip: ChainTip{Slot: 3, ID: hashA, Height: 1}}
	s := newChainSession(t, source)
	// As Ogmios does, the connection starts at the origin: the first reply
	// is a roll-backward to it and the cursor's own events follow.
	s.requireResult(
		"nextBlock",
		"",
		`{"direction":"backward","point":"origin","tip":{"slot":3,"id":"`+
			hashA+`","height":1}}`,
	)
	require.Equal(t, 1, source.origins)
	source.cursors[0].events <- rollbackEvent(2)
	s.requireResult(
		"nextBlock",
		"",
		`{"direction":"backward","point":{"slot":2,"id":"`+hashA+`"},`+
			`"tip":{"slot":99,"id":"`+hashB+`","height":9}}`,
	)

	// A failed intersection leaves the connection where it was: the cursor
	// it already has keeps serving, and no new origin rollback is reported.
	otherSource := &fakeChain{tip: ChainTip{Origin: true}}
	other := newChainSession(t, otherSource)
	other.requireResult(
		"nextBlock",
		"",
		`{"direction":"backward","point":"origin","tip":"origin"}`,
	)
	other.requireError(
		"findIntersection",
		`{"points":[]}`,
		`{"code":1000,"message":"No intersection found.","data":{"tip":"origin"}}`,
	)
	otherSource.cursors[0].events <- rollbackEvent(2)
	other.requireResult(
		"nextBlock",
		"",
		`{"direction":"backward","point":{"slot":2,"id":"`+hashA+`"},`+
			`"tip":{"slot":99,"id":"`+hashB+`","height":9}}`,
	)
	require.Len(t, otherSource.cursors, 1)
}

// The expected messages are Ogmios v7.0.0's replies to the same requests; it
// answers them as unmatched, so the reply names no method.
func TestChainSyncRejectsMalformedParams(t *testing.T) {
	t.Parallel()
	s := newChainSession(t, &fakeChain{})
	hash := strings.Repeat("a", 64)
	for name, test := range map[string]struct {
		params  string
		message string
	}{
		"missing params": {"", `field "params" not found`},
		"missing points": {`{}`, `field "points" not found`},
		"points not an array": {
			`{"points":"origin"}`,
			"parsing [] failed, expected Array, but encountered String",
		},
		"points an object": {
			`{"points":{}}`,
			"parsing [] failed, expected Array, but encountered Object",
		},
		"wrong string": {
			`{"points":["genesis"]}`,
			"invalid item [0]: parsing Point failed, expected Object, but " +
				"encountered String",
		},
		"number point": {
			`{"points":[1]}`,
			"invalid item [0]: parsing Point failed, expected Object, but " +
				"encountered Number",
		},
		"missing slot": {
			`{"points":["origin",{"id":"` + hash + `"}]}`,
			`invalid item [1]: key "slot" not found`,
		},
		"missing id": {
			`{"points":[{"slot":1}]}`,
			`invalid item [0]: key "id" not found`,
		},
		"short hash": {
			`{"points":[{"slot":1,"id":"abcd"}]}`,
			"invalid item [0]: cannot decode given hash digest from base16 " +
				"text",
		},
		"bad hex": {
			`{"points":[{"slot":1,"id":"` + strings.Repeat("g", 64) + `"}]}`,
			"invalid item [0]: cannot decode given hash digest from base16 " +
				"text",
		},
		"negative slot": {
			`{"points":[{"slot":-1.0,"id":"` + hash + `"}]}`,
			"invalid item [0].slot: parsing Word64 failed, value is either " +
				"floating or will cause over or underflow -1.0",
		},
		"fractional slot": {
			`{"points":[{"slot":5.5,"id":"` + hash + `"}]}`,
			"invalid item [0].slot: parsing Word64 failed, value is either " +
				"floating or will cause over or underflow 5.5",
		},
		"huge slot": {
			`{"points":[{"slot":99999999999999999999999e0,"id":"` + hash + `"}]}`,
			"invalid item [0].slot: parsing Word64 failed, value is either " +
				"floating or will cause over or underflow " +
				"9.9999999999999999999999e22",
		},
		"string slot": {
			`{"points":[{"slot":"1","id":"` + hash + `"}]}`,
			"invalid item [0].slot: parsing Word64 failed, expected " +
				"Number, but encountered String",
		},
		"string slot and no id": {
			`{"points":[{"slot":"x"}]}`,
			"invalid item [0].slot: parsing Word64 failed, expected " +
				"Number, but encountered String",
		},
		"null slot": {
			`{"points":[{"slot":null,"id":"` + hash + `"}]}`,
			"invalid item [0].slot: parsing Word64 failed, expected " +
				"Number, but encountered Null",
		},
		"number id": {
			`{"points":[{"slot":1,"id":7}]}`,
			"invalid item [0].id: parsing Text failed, expected String, " +
				"but encountered Number",
		},
		"null id": {
			`{"points":[{"slot":1,"id":null}]}`,
			"invalid item [0].id: parsing Text failed, expected String, " +
				"but encountered Null",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.JSONEq(
				t,
				`{"jsonrpc":"2.0","error":{"code":-32600,"message":`+
					mustJSON(t, "Invalid request: "+test.message+".")+
					`},"id":1}`,
				s.call("findIntersection", test.params),
			)
		})
	}
}

// Aeson accepts an integral number in any notation as a Word64.
func TestChainSyncAcceptsAnIntegralSlotInAnyNotation(t *testing.T) {
	t.Parallel()
	source := &fakeChain{}
	s := newChainSession(t, source)
	hash := strings.Repeat("a", 64)
	for _, slot := range []string{`5`, `5.0`, `5e0`, `0.5e1`} {
		s.requireError(
			"findIntersection",
			`{"points":[{"slot":`+slot+`,"id":"`+hash+`"}]}`,
			`{"code":1000,"message":"No intersection found.","data":{"tip":`+
				`{"slot":0,"id":"","height":0}}}`,
		)
		require.Equal(
			t, ChainPoint{Slot: 5, ID: hash}, source.asked[len(source.asked)-1][0],
		)
	}
}

func TestShowScientificFormatsAsHaskellDoes(t *testing.T) {
	t.Parallel()
	for literal, expected := range map[string]string{
		"-1.0":                      "-1.0",
		"-1":                        "-1.0",
		"5.5":                       "5.5",
		"0":                         "0.0",
		"0.25":                      "0.25",
		"0.05":                      "5.0e-2",
		"1234567":                   "1234567.0",
		"12345678":                  "1.2345678e7",
		"123456789":                 "1.23456789e8",
		"1e22":                      "1.0e22",
		"99999999999999999999999e0": "9.9999999999999999999999e22",
		"-3e-2":                     "-3.0e-2",
		"1.5e-12":                   "1.5e-12",
	} {
		require.Equal(t, expected, showScientific(literal), literal)
	}
}

func TestChainSyncClosesCursorsItReplacesAndOnRelease(t *testing.T) {
	t.Parallel()
	known := ChainPoint{Slot: 7, ID: hashA}
	source := &fakeChain{known: map[ChainPoint]struct{}{known: {}}}
	session := newSessionFactory(&txSubmission{}, nil, source, nil, nil)()
	s := monitorSession{t, session}
	params := `{"points":[{"slot":7,"id":"` + hashA + `"}]}`
	_ = s.call("findIntersection", params)
	_ = s.call("findIntersection", params)
	require.Len(t, source.cursors, 2)
	require.True(t, source.cursors[0].isClosed(), "the replaced cursor")
	require.False(t, source.cursors[1].isClosed())
	session.release()
	require.True(t, source.cursors[1].isClosed(), "release on disconnect")
}

func TestChainSyncUnavailableWithoutASource(t *testing.T) {
	t.Parallel()
	s := newChainSession(t, nil)
	for _, call := range []struct{ method, params string }{
		{"nextBlock", ""},
		{"findIntersection", `{"points":["origin"]}`},
	} {
		body := s.call(call.method, call.params)
		require.Contains(t, body, `"code":-32603`)
		require.Contains(t, body, "chain synchronization unavailable")
	}
}

func (f *fakeChain) cursorCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.cursors)
}

func (f *fakeChain) cursor(i int) *fakeCursor {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cursors[i]
}

func readReply(t *testing.T, conn *websocket.Conn) map[string]json.RawMessage {
	t.Helper()
	_, body, err := conn.ReadMessage()
	require.NoError(t, err)
	var reply map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(body, &reply))
	return reply
}

func rollbackEvent(slot uint64) ChainEvent {
	return ChainEvent{
		RollBackTo: ChainPoint{Slot: slot, ID: hashA},
		Tip:        ChainTip{Slot: 99, ID: hashB, Height: 9},
	}
}

func TestWebSocketChainSyncPipelinedRequestsAnswerInOrder(t *testing.T) {
	t.Parallel()
	source := &fakeChain{prefill: []ChainEvent{
		rollbackEvent(1), rollbackEvent(2), rollbackEvent(3),
	}}
	_, url := startTestServer(t, newSessionFactory(&txSubmission{}, nil, source, nil, nil))
	conn := dialWebSocket(t, url)
	ids := []string{`"a"`, `2`, `{"k":"v"}`, `null`}
	for _, id := range ids {
		require.NoError(t, conn.WriteMessage(
			websocket.TextMessage,
			[]byte(`{"jsonrpc":"2.0","method":"nextBlock","id":`+id+`}`),
		))
	}
	for i, id := range ids {
		reply := readReply(t, conn)
		require.JSONEq(t, id, string(reply["id"]), "reply %d", i)
		require.JSONEq(t, `"nextBlock"`, string(reply["method"]))
		var result struct {
			Direction string          `json:"direction"`
			Point     json.RawMessage `json:"point"`
		}
		require.NoError(t, json.Unmarshal(reply["result"], &result))
		require.Equal(t, "backward", result.Direction)
		if i == 0 {
			require.JSONEq(t, `"origin"`, string(result.Point))
			continue
		}
		require.JSONEq(
			t,
			`{"slot":`+strconv.Itoa(i)+`,"id":"`+hashA+`"}`,
			string(result.Point),
		)
	}
}

// waitingNextBlock opens a connection whose second nextBlock waits in the
// cursor, after the first has been answered with the initial roll-backward.
func waitingNextBlock(
	t *testing.T,
	source *fakeChain,
	url string,
) *websocket.Conn {
	t.Helper()
	conn := dialWebSocket(t, url)
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","method":"nextBlock","id":1}`),
	))
	reply := readReply(t, conn)
	require.JSONEq(t, `1`, string(reply["id"]))
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","method":"nextBlock","id":2}`),
	))
	testutil.WaitForCondition(
		t,
		func() bool {
			return source.cursorCount() == 1 && source.cursor(0).hasWaited()
		},
		testutil.AsyncWait,
		"the second nextBlock waits in the cursor",
	)
	return conn
}

func TestWebSocketAWaitingNextBlockLeavesOtherMethodsServed(t *testing.T) {
	t.Parallel()
	source := &fakeChain{}
	_, url := startTestServer(t, newSessionFactory(&txSubmission{}, nil, source, nil, nil))
	conn := waitingNextBlock(t, source, url)
	// The chain has nothing to report, yet another protocol still answers.
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","method":"sizeOfMempool","id":3}`),
	))
	reply := readReply(t, conn)
	require.JSONEq(t, `3`, string(reply["id"]))
	require.JSONEq(t, `"sizeOfMempool"`, string(reply["method"]))

	source.cursor(0).events <- rollbackEvent(4)
	reply = readReply(t, conn)
	require.JSONEq(t, `2`, string(reply["id"]))
	require.JSONEq(t, `"nextBlock"`, string(reply["method"]))
}

func TestWebSocketDisconnectClosesAWaitingCursor(t *testing.T) {
	t.Parallel()
	source := &fakeChain{}
	_, url := startTestServer(t, newSessionFactory(&txSubmission{}, nil, source, nil, nil))
	conn := waitingNextBlock(t, source, url)
	require.NoError(t, conn.Close())
	testutil.WaitForCondition(
		t,
		func() bool { return source.cursor(0).isClosed() },
		testutil.AsyncWait,
		"the cursor of a disconnected client is closed",
	)
}

func TestServerStopClosesAWaitingCursor(t *testing.T) {
	t.Parallel()
	source := &fakeChain{}
	server, url := startTestServer(
		t, newSessionFactory(&txSubmission{}, nil, source, nil, nil),
	)
	_ = waitingNextBlock(t, source, url)
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
	defer cancel()
	require.NoError(t, server.Stop(ctx))
	require.True(
		t, source.cursor(0).isClosed(), "stopping the server ends the wait",
	)
}

func TestWebSocketFindIntersectionDuringNextBlockIsRefused(t *testing.T) {
	t.Parallel()
	known := ChainPoint{Slot: 7, ID: hashA}
	source := &fakeChain{
		known:   map[ChainPoint]struct{}{known: {}},
		prefill: []ChainEvent{rollbackEvent(1)},
	}
	_, url := startTestServer(t, newSessionFactory(&txSubmission{}, nil, source, nil, nil))
	conn := dialWebSocket(t, url)
	// The first reply is the initial roll-backward; the cursor then has
	// nothing more, so the second nextBlock waits.
	for _, request := range []string{
		`{"jsonrpc":"2.0","method":"nextBlock","id":1}`,
		`{"jsonrpc":"2.0","method":"nextBlock","id":2}`,
		`{"jsonrpc":"2.0","method":"nextBlock","id":3}`,
	} {
		require.NoError(
			t, conn.WriteMessage(websocket.TextMessage, []byte(request)),
		)
	}
	reply := readReply(t, conn)
	require.JSONEq(t, `1`, string(reply["id"]))
	reply = readReply(t, conn)
	require.JSONEq(t, `2`, string(reply["id"]))
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","method":"findIntersection","params":`+
			`{"points":[{"slot":7,"id":"`+hashA+`"}]},"id":4}`),
	))
	reply = readReply(t, conn)
	require.JSONEq(t, `4`, string(reply["id"]))
	require.JSONEq(t, `"findIntersection"`, string(reply["method"]))
	require.JSONEq(
		t,
		`{"code":1001,"message":"Cannot interleave 'findIntersection' `+
			`requests with 'nextBlock'. Note that you should never face `+
			`this error. If you do, please open an issue."}`,
		string(reply["error"]),
	)
	require.Equal(t, 1, source.cursorCount(), "the intersection did not run")

	// Once the pending request is answered, an intersection is accepted.
	source.cursor(0).events <- rollbackEvent(5)
	reply = readReply(t, conn)
	require.JSONEq(t, `3`, string(reply["id"]))
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","method":"findIntersection","params":`+
			`{"points":[{"slot":7,"id":"`+hashA+`"}]},"id":5}`),
	))
	reply = readReply(t, conn)
	require.JSONEq(t, `5`, string(reply["id"]))
	require.Contains(t, string(reply["result"]), "intersection")
}

// A Byron main block's slot is its epoch times the network's epoch length
// plus its slot in the epoch.
func TestChainSyncByronSlotsUseTheNetworksEpochLength(t *testing.T) {
	t.Parallel()
	block := gouroborosBlock(
		t, "internal/testdata/byron_block.hex", gledger.BlockTypeByronMain,
	)
	byronBlock, ok := block.(*byron.ByronMainBlock)
	require.True(t, ok)
	id := byronBlock.BlockHeader.ConsensusData.SlotId
	require.NotZero(t, id.Epoch, "a block past the first epoch tells the lengths apart")

	for _, length := range []uint64{0, byron.ByronSlotsPerEpoch, 4320} {
		source := &fakeChain{prefill: []ChainEvent{
			{Block: block, ByronEpochSlots: length},
		}}
		s := newChainSession(t, source)
		s.call("nextBlock", "") // the initial roll-backward
		var reply struct {
			Result struct {
				Block struct {
					Slot uint64 `json:"slot"`
				} `json:"block"`
			} `json:"result"`
		}
		require.NoError(t, json.Unmarshal(
			[]byte(s.call("nextBlock", "")), &reply,
		))
		expected := length
		if expected == 0 {
			expected = byron.ByronSlotsPerEpoch
		}
		require.Equal(
			t, id.Epoch*expected+id.Slot, reply.Result.Block.Slot,
			"epoch length %d", length,
		)
	}
}

// valueBlock stands for a block that cannot be rendered.
func TestChainSyncRetriesAnEventItCouldNotRender(t *testing.T) {
	t.Parallel()
	known := ChainPoint{Slot: 7, ID: hashA}
	source := &fakeChain{
		known: map[ChainPoint]struct{}{known: {}},
		prefill: []ChainEvent{
			{Block: valueBlock{}},
			rollbackEvent(5),
		},
	}
	s := newChainSession(t, source)
	params := `{"points":[{"slot":7,"id":"` + hashA + `"}]}`
	s.call("findIntersection", params)
	s.call("nextBlock", "") // the initial roll-backward

	// The client never received the block, so the cursor must not move on to
	// the event behind it.
	for range 2 {
		body := s.call("nextBlock", "")
		require.Contains(t, body, `"code":-32603`)
		require.NotContains(t, body, `"direction"`)
	}
	require.Len(t, source.cursors[0].events, 1, "the rollback is not consumed")

	// A new intersection starts over on a fresh cursor.
	s.call("findIntersection", params)
	s.call("nextBlock", "")
	<-source.cursors[1].events // the event the first cursor failed on
	s.requireResult(
		"nextBlock",
		"",
		`{"direction":"backward","point":{"slot":5,"id":"`+hashA+`"},`+
			`"tip":{"slot":99,"id":"`+hashB+`","height":9}}`,
	)
}

func TestWebSocketFindIntersectionWithABadEnvelopeIsNotRefused(t *testing.T) {
	t.Parallel()
	source := &fakeChain{}
	_, url := startTestServer(t, newSessionFactory(&txSubmission{}, nil, source, nil, nil))
	conn := waitingNextBlock(t, source, url)
	// With a nextBlock pending, a request that dispatch would reject anyway
	// gets that rejection, not the interleave refusal, and gets it at once,
	// ahead of the pending nextBlock, as official Ogmios answers it.
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"method":"findIntersection","params":{"points":[]},"id":9}`),
	))
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","method":"sizeOfMempool","id":3}`),
	))
	reply := readReply(t, conn)
	require.JSONEq(t, `9`, string(reply["id"]))
	require.Contains(t, string(reply["error"]), "-32600")
	require.NotContains(t, string(reply["error"]), "1001")
	reply = readReply(t, conn)
	require.JSONEq(t, `3`, string(reply["id"]))
	source.cursor(0).events <- rollbackEvent(4)
	reply = readReply(t, conn)
	require.JSONEq(t, `2`, string(reply["id"]))
}

func TestWebSocketMalformedNextBlockDoesNotLiftTheInterleaveGuard(t *testing.T) {
	t.Parallel()
	source := &fakeChain{}
	_, url := startTestServer(t, newSessionFactory(&txSubmission{}, nil, source, nil, nil))
	conn := waitingNextBlock(t, source, url)
	// A nextBlock without jsonrpc is never admitted, so answering it must
	// not count against the pending one. It is answered at once, ahead of
	// that one, as official Ogmios answers it.
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage, []byte(`{"method":"nextBlock","id":7}`),
	))
	reply := readReply(t, conn)
	require.JSONEq(t, `7`, string(reply["id"]))
	require.Contains(t, string(reply["error"]), "-32600")
	source.cursor(0).events <- rollbackEvent(4)
	reply = readReply(t, conn)
	require.JSONEq(t, `2`, string(reply["id"]))
	// A genuine nextBlock is pending again; the malformed one is answered.
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage, []byte(`{"jsonrpc":"2.0","method":"nextBlock","id":8}`),
	))
	require.NoError(t, conn.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","method":"findIntersection","params":`+
			`{"points":[{"slot":7,"id":"`+hashA+`"}]},"id":9}`),
	))
	reply = readReply(t, conn)
	require.JSONEq(t, `9`, string(reply["id"]))
	require.Contains(t, string(reply["error"]), "1001")
}

// Ogmios serves chain sync over HTTP POST, each request on a session of its
// own: an intersection is found and dropped, and nextBlock starts at the
// origin. The cursor each request opens is closed with its response.
func TestChainSyncIsServedOverHTTPOneRequestAtATime(t *testing.T) {
	t.Parallel()
	point := ChainPoint{Slot: 7, ID: hashA}
	source := &fakeChain{
		tip:   ChainTip{Slot: 9, ID: hashB, Height: 3},
		known: map[ChainPoint]struct{}{point: {}},
	}
	transport := &transport{
		newSession: newSessionFactory(&txSubmission{}, nil, source, nil, nil),
	}
	post := func(body string) string {
		request := httptest.NewRequest(
			http.MethodPost, "/", strings.NewReader(body),
		)
		response := httptest.NewRecorder()
		transport.serve(response, request)
		require.Equal(t, http.StatusOK, response.Code, body)
		return response.Body.String()
	}
	tip := `{"slot":9,"id":"` + hashB + `","height":3}`
	require.JSONEq(t,
		`{"jsonrpc":"2.0","method":"findIntersection","result":`+
			`{"intersection":{"slot":7,"id":"`+hashA+`"},"tip":`+tip+
			`},"id":1}`,
		post(`{"jsonrpc":"2.0","method":"findIntersection","params":`+
			`{"points":[{"slot":7,"id":"`+hashA+`"}]},"id":1}`))
	require.JSONEq(t,
		`{"jsonrpc":"2.0","method":"nextBlock","result":`+
			`{"direction":"backward","point":"origin","tip":`+tip+`},"id":2}`,
		post(`{"jsonrpc":"2.0","method":"nextBlock","id":2}`))
	require.Equal(t, 2, source.cursorCount())
	for i := range 2 {
		require.True(t, source.cursor(i).isClosed(), "cursor %d", i)
	}
}

func TestWord64OfReadsOnlyTheNotation(t *testing.T) {
	t.Parallel()
	for literal, expected := range map[string]struct {
		value uint64
		ok    bool
	}{
		"0":                        {0, true},
		"-0":                       {0, true},
		"5":                        {5, true},
		"5.0":                      {5, true},
		"0.5e1":                    {5, true},
		"50e-1":                    {5, true},
		"18446744073709551615":     {18446744073709551615, true},
		"1.8446744073709551615e19": {18446744073709551615, true},
		"18446744073709551616":     {0, false},
		"-1":                       {0, false},
		"5.5":                      {0, false},
		"1e-1":                     {0, false},
		"1e20":                     {0, false},
		"1e99999999999999999999":   {0, false},
		"0e99999999999999999999":   {0, true},
		"1e-99999999999999999999":  {0, false},
	} {
		value, ok := word64Of(literal)
		require.Equal(t, expected.ok, ok, literal)
		require.Equal(t, expected.value, value, literal)
	}
}
