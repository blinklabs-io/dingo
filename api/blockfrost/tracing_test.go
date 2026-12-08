package blockfrost

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestHandlerExportsRequestSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		require.NoError(t, provider.Shutdown(context.Background()))
	})

	server := New(BlockfrostConfig{}, nil, nil)
	response := httptest.NewRecorder()
	server.handler().ServeHTTP(response,
		httptest.NewRequest(http.MethodGet, "/api/v0/", nil),
	)
	require.Equal(t, http.StatusOK, response.Code)
	spans := recorder.Ended()
	require.Len(t, spans, 1)
	require.Equal(t, "GET /api/v0/{$}", spans[0].Name())
}
