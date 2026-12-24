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
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestOgmiosHTTPAndWebSocketTraceRequests(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		otel.SetTextMapPropagator(previousPropagator)
		require.NoError(t, provider.Shutdown(context.Background()))
	})

	_, wsURL := startTestServer(t, func() session {
		return session{methods: map[string]rpcMethod{
			"count": func(context.Context, json.RawMessage) (any, *rpcError) {
				return 1, nil
			},
		}}
	})
	const parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	request, err := http.NewRequestWithContext(
		t.Context(), http.MethodPost,
		"http"+strings.TrimPrefix(wsURL, "ws"),
		strings.NewReader(`{"jsonrpc":"2.0","method":"count","id":1}`),
	)
	require.NoError(t, err)
	request.Header.Set("traceparent", parent)
	response, err := testutil.NewHTTPClient(t).Do(request)
	require.NoError(t, err)
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.JSONEq(t,
		`{"jsonrpc":"2.0","method":"count","result":1,"id":1}`,
		string(body),
	)

	dialer := websocket.Dialer{HandshakeTimeout: testutil.AsyncWait}
	conn, _, err := dialer.DialContext(t.Context(), wsURL, http.Header{
		"Origin":      {"https://wallet.example"},
		"traceparent": {parent},
	})
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(testutil.AsyncWait)))
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(
		`{"jsonrpc":"2.0","method":"count","id":2}`,
	)))
	requireResponse(t, conn,
		`{"jsonrpc":"2.0","method":"count","result":1,"id":2}`,
	)
	require.NoError(t, conn.Close())

	testutil.WaitForCondition(t, func() bool { return len(recorder.Ended()) == 4 },
		testutil.AsyncWait, "spans end",
	)
	spans := recorder.Ended()
	var httpSpan, wsSpan sdktrace.ReadOnlySpan
	var messageSpans []sdktrace.ReadOnlySpan
	for _, span := range spans {
		switch span.Name() {
		case "POST /":
			httpSpan = span
		case "GET /":
			wsSpan = span
		case "ogmios count":
			messageSpans = append(messageSpans, span)
		}
	}
	require.NotNil(t, httpSpan)
	require.NotNil(t, wsSpan)
	require.Len(t, messageSpans, 2)
	for _, span := range []sdktrace.ReadOnlySpan{httpSpan, wsSpan} {
		require.Equal(t, "0123456789abcdef0123456789abcdef",
			span.SpanContext().TraceID().String(),
		)
		require.Equal(t, "0123456789abcdef", span.Parent().SpanID().String())
	}
	for _, span := range messageSpans {
		require.Equal(t, "0123456789abcdef0123456789abcdef",
			span.SpanContext().TraceID().String(),
		)
		require.Contains(t,
			[]string{httpSpan.SpanContext().SpanID().String(),
				wsSpan.SpanContext().SpanID().String()},
			span.Parent().SpanID().String(),
		)
	}
}
