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
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/stretchr/testify/require"
)

func TestOgmiosV7Envelope(t *testing.T) {
	t.Parallel()
	// The test handler proves successful wire envelopes without implementing a
	// Cardano mini-protocol in the transport.
	s := session{
		methods: map[string]rpcMethod{
			"test": func(_ context.Context, params json.RawMessage) (any, *rpcError) {
				return params, nil
			},
		},
	}
	for _, tc := range []struct {
		name   string
		input  string
		want   string
		status int
	}{
		{
			name:   "missing ID has a null response ID",
			input:  `{"jsonrpc":"2.0","method":"test","params":{"key":42}}`,
			want:   `{"jsonrpc":"2.0","method":"test","result":{"key":42},"id":null}`,
			status: http.StatusOK,
		},
		{
			name:   "explicit null ID",
			input:  `{"jsonrpc":"2.0","method":"test","id":null}`,
			want:   `{"jsonrpc":"2.0","method":"test","result":null,"id":null}`,
			status: http.StatusOK,
		},
		{
			name:   "raw free form ID",
			input:  `{"jsonrpc":"2.0","method":"test","id":{ "n": 9007199254740993, "s": "<\u0061>" }}`,
			want:   `{"jsonrpc":"2.0","method":"test","result":null,"id":{ "n": 9007199254740993, "s": "<\u0061>" }}`,
			status: http.StatusOK,
		},
		{
			name:   "unknown method reflects ID",
			input:  `{"jsonrpc":"2.0","method":"unknown","id":1.230e+40}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: unknown method in 'method' (beware names are case-sensitive)."},"id":1.230e+40}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "wrong jsonrpc version",
			input:  `{"jsonrpc":"1.0","method":"test","id":1}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: invalid value for field 'jsonrpc': should be '2.0'."},"id":1}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "unknown ledger state query",
			input:  `{"jsonrpc":"2.0","method":"queryLedgerState/nope","params":5,"id":1}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: Error in $.params: unknown query name."},"id":1}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "unknown network query",
			input:  `{"jsonrpc":"2.0","method":"queryNetworkX","id":1}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: Error in $.params: unknown query name."},"id":1}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "null version is missing",
			input:  `{"jsonrpc":null,"method":"queryNetwork/startTime","id":1}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: missing required field 'jsonrpc'."},"id":1}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "unknown query checks the version first",
			input:  `{"jsonrpc":"1.0","method":"queryLedgerState/nope","id":1}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: invalid value for field 'jsonrpc': should be '2.0'."},"id":1}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "unknown query without a version",
			input:  `{"method":"queryNetwork/nope","id":1}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: missing required field 'jsonrpc'."},"id":1}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "query name not at the start",
			input:  `{"jsonrpc":"2.0","method":"xqueryNetwork/tip","id":1}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: invalid value for field 'method': should be 'queryLedgerState'."},"id":1}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "other unknown query-like method",
			input:  `{"jsonrpc":"2.0","method":"queryFoo","id":1}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: unknown method in 'method' (beware names are case-sensitive)."},"id":1}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "missing method reflects ID",
			input:  `{"jsonrpc":"2.0","id":false}`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: field 'method' must be present and be a string."},"id":false}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "batch of valid requests",
			input:  `[{"jsonrpc":"2.0","method":"test","id":1}]`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: must be a well-formed JSON object."},"id":null}`,
			status: http.StatusBadRequest,
		},
		{
			name:   "malformed JSON",
			input:  `{"jsonrpc":"2.0"`,
			want:   `{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid request: must be a well-formed JSON object."},"id":null}`,
			status: http.StatusBadRequest,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			transport := &transport{newSession: func() session { return s }}
			response := httptest.NewRecorder()
			request := httptest.NewRequest(
				http.MethodPost,
				"/",
				strings.NewReader(tc.input),
			)
			transport.serve(response, request)
			require.Equal(t, tc.status, response.Code)
			require.Equal(t, tc.want, response.Body.String())
			require.Equal(
				t, "application/json; charset=utf-8",
				response.Header().Get("Content-Type"),
			)
		})
	}
}

func TestHTTPRequestsHaveSeparateSessions(t *testing.T) {
	t.Parallel()
	released := 0
	transport := &transport{
		newSession: func() session {
			calls := 0
			return session{
				methods: map[string]rpcMethod{
					"test": func(context.Context, json.RawMessage) (any, *rpcError) {
						calls++
						return calls, nil
					},
				},
				release: func() { released++ },
			}
		},
	}
	for range 2 {
		request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(
			`{"jsonrpc":"2.0","method":"test"}`,
		))
		response := httptest.NewRecorder()
		transport.serve(response, request)
		require.Equal(t, http.StatusOK, response.Code)
		require.JSONEq(
			t,
			`{"jsonrpc":"2.0","method":"test","result":1,"id":null}`,
			response.Body.String(),
		)
	}
	require.Equal(t, 2, released)
}

// Official Ogmios v7.0.0 answers an HTTP method it does not serve with 406 and
// an empty body, and an unknown path with 404 and an empty body.
func TestUnsupportedHTTPRequestsAnswerAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	transport := &transport{health: &health{}}
	for _, c := range []struct {
		method, path string
		status       int
	}{
		{http.MethodPut, "/", http.StatusNotAcceptable},
		{http.MethodDelete, "/", http.StatusNotAcceptable},
		{http.MethodPatch, "/", http.StatusNotAcceptable},
		{http.MethodHead, "/", http.StatusNotAcceptable},
		{http.MethodPost, "/health", http.StatusNotAcceptable},
		{http.MethodPut, "/health", http.StatusNotAcceptable},
		{http.MethodGet, "/nope", http.StatusNotFound},
		{http.MethodPost, "/nope", http.StatusNotFound},
	} {
		request := httptest.NewRequest(c.method, c.path, nil)
		response := httptest.NewRecorder()
		transport.serve(response, request)
		require.Equal(t, c.status, response.Code, "%s %s", c.method, c.path)
		require.Empty(t, response.Body.String(), "%s %s", c.method, c.path)
		require.Empty(t, response.Header().Get("Allow"), "%s %s",
			c.method, c.path)
	}
}

// countingReader serves n zero bytes and records how many were read.
type countingReader struct {
	remaining int64
	read      int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	if c.remaining <= 0 {
		return 0, io.EOF
	}
	n := min(int64(len(p)), c.remaining)
	clear(p[:n])
	c.remaining -= n
	c.read += n
	return int(n), nil
}

func TestHTTPBodyLimit(t *testing.T) {
	t.Parallel()
	const limit = 1024
	for _, tc := range []struct {
		name       string
		limit      int64
		size       int64
		wantStatus int
		wantRead   func(int64) bool
	}{
		{
			name: "unset admits a large body", limit: 0, size: 4 * limit,
			wantStatus: http.StatusBadRequest,
			wantRead:   func(read int64) bool { return read == 4*limit },
		},
		{
			name: "at the limit", limit: limit, size: limit,
			wantStatus: http.StatusBadRequest,
			wantRead:   func(read int64) bool { return read == limit },
		},
		{
			name: "over the limit", limit: limit, size: 4 * limit,
			wantStatus: http.StatusRequestEntityTooLarge,
			wantRead:   func(read int64) bool { return read <= limit+1 },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			transport := &transport{
				maxRequestBytes: tc.limit,
				newSession:      func() session { return session{} },
			}
			body := &countingReader{remaining: tc.size}
			request := httptest.NewRequest(http.MethodPost, "/", body)
			response := httptest.NewRecorder()
			transport.serve(response, request)
			// A zero-filled body is not JSON, so a body that gets through
			// the limit is answered 400 by the dispatcher.
			require.Equal(t, tc.wantStatus, response.Code)
			require.True(t, tc.wantRead(body.read), "read %d", body.read)
		})
	}
}

// largestAdditionalUtxo returns the largest additionalUtxo entry a mainnet
// output can produce, as far as JSON size goes: as many assets as the
// ledger's compact value representation admits, with one-byte names, and an
// inline datum filling the rest of an output a 16384 byte transaction can
// create. The entry must parse, and its output must respect maxValSize and
// fit such a transaction.
func largestAdditionalUtxo(t *testing.T) []byte {
	t.Helper()
	value := map[string]any{"ada": map[string]any{"lovelace": 1000000}}
	for p := range 6 {
		names := map[string]any{"": 1}
		for name := range 246 {
			names[hex.EncodeToString([]byte{byte(name)})] = 1
		}
		value[hex.EncodeToString(bytes.Repeat([]byte{byte(p + 1)}, 28))] = names
	}
	chunks := make([][]byte, 165)
	for i := range chunks {
		chunks[i] = bytes.Repeat([]byte{0xab}, 64)
	}
	datum, err := cbor.Encode(chunks)
	require.NoError(t, err)
	addr, err := lcommon.NewAddressFromBytes(
		append([]byte{0x01}, bytes.Repeat([]byte{0xcd}, 56)...),
	)
	require.NoError(t, err)
	entry, err := json.Marshal(map[string]any{
		"transaction": map[string]any{"id": strings.Repeat("ef", 32)},
		"index":       0,
		"address":     addr.String(),
		"value":       value,
		"datum":       hex.EncodeToString(datum),
	})
	require.NoError(t, err)

	utxo, err := parseAdditionalUtxoEntry(entry)
	require.NoError(t, err)
	encodedValue, err := cbor.Encode(mary.MaryTransactionOutputValue{
		Amount: utxo.Output.Amount().Uint64(),
		Assets: utxo.Output.Assets(),
	})
	require.NoError(t, err)
	require.LessOrEqual(t, len(encodedValue), 5000, "value exceeds maxValSize")
	require.LessOrEqual(
		t, len(utxo.Output.Cbor()), 16000,
		"output does not fit a 16384 byte transaction",
	)
	return entry
}

// legitimateRequestBytes is a 16384 byte transaction as hex and 455 of the
// largest additionalUtxo entries, each followed by a comma.
func legitimateRequestBytes(t *testing.T) int {
	t.Helper()
	return 2*16384 + 455*(len(largestAdditionalUtxo(t))+1)
}

func TestDefaultHTTPBodyLimit(t *testing.T) {
	t.Parallel()
	legitimate := int64(legitimateRequestBytes(t))
	require.Greater(t, DefaultMaxRequestBytes, legitimate)
	for _, tc := range []struct {
		name       string
		size       int64
		wantStatus int
	}{
		{"legitimate request", legitimate, http.StatusBadRequest},
		{"at the default", DefaultMaxRequestBytes, http.StatusBadRequest},
		{
			"one byte over the default", DefaultMaxRequestBytes + 1,
			http.StatusRequestEntityTooLarge,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			transport := &transport{
				maxRequestBytes: DefaultMaxRequestBytes,
				newSession:      func() session { return session{} },
			}
			body := &countingReader{remaining: tc.size}
			response := httptest.NewRecorder()

			transport.serve(
				response, httptest.NewRequest(http.MethodPost, "/", body),
			)

			// A zero-filled body is not JSON, so one within the limit is
			// answered 400 by the dispatcher after being read in full.
			require.Equal(t, tc.wantStatus, response.Code)
			if tc.wantStatus == http.StatusBadRequest {
				require.Equal(t, tc.size, body.read)
			} else {
				require.LessOrEqual(t, body.read, DefaultMaxRequestBytes+1)
			}
		})
	}
}
