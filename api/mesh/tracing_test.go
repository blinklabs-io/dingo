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

package mesh

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestServerTracesCORSPreflight(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		require.NoError(t, provider.Shutdown(context.Background()))
	})

	const allowed = "https://wallet.example"
	_, baseURL := startTestServer(t, newTestDeps(), func(c *ServerConfig) {
		c.CORSAllowedOrigins = []string{allowed}
	})
	for _, tc := range []struct {
		origin string
		status int
	}{
		{allowed, http.StatusNoContent},
		{"https://evil.example", http.StatusForbidden},
	} {
		response := preflight(t, baseURL, tc.origin)
		require.Equal(t, tc.status, response.StatusCode)
		require.NoError(t, response.Body.Close())
	}
	require.Eventually(t, func() bool { return len(recorder.Ended()) == 2 },
		5*time.Second, 10*time.Millisecond,
	)
	for _, span := range recorder.Ended() {
		require.Equal(t, "OPTIONS /unmatched", span.Name())
	}
}
