package apitracing

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestHandlerTracesRouteAndPropagatesParent(t *testing.T) {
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

	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, http.NewResponseController(w).SetWriteDeadline(time.Now()))
		_, child := otel.Tracer("test").Start(r.Context(), "query")
		child.End()
		w.WriteHeader(http.StatusAccepted)
		w.WriteHeader(http.StatusInternalServerError)
	})
	handler := Handler(mux, mux, "test-api")
	req := httptest.NewRequest(http.MethodGet, "/items/private-value", nil)
	req = req.WithContext(tracing.WithChainInstance(req.Context(), "preview"))
	req.Header.Set("traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")
	response := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	handler.ServeHTTP(response, req)
	require.True(t, response.armed)
	require.Equal(t, http.StatusAccepted, response.Code)

	spans := recorder.Ended()
	require.Len(t, spans, 2)
	var serverSpan sdktrace.ReadOnlySpan
	var childSpan sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.Name() == "GET /items/{id}" {
			serverSpan = span
		} else if span.Name() == "query" {
			childSpan = span
		}
	}
	require.NotNil(t, serverSpan)
	require.NotNil(t, childSpan)
	require.Equal(t, serverSpan.SpanContext().SpanID(), childSpan.Parent().SpanID())
	require.Equal(t, "0123456789abcdef0123456789abcdef", serverSpan.SpanContext().TraceID().String())
	require.Equal(t, "0123456789abcdef", serverSpan.Parent().SpanID().String())
	var routeFound, statusFound, chainFound bool
	for _, attr := range serverSpan.Attributes() {
		if string(attr.Key) == "http.route" {
			require.Equal(t, "/items/{id}", attr.Value.AsString())
			routeFound = true
		}
		if string(attr.Key) == "http.response.status_code" {
			require.Equal(t, int64(http.StatusAccepted), attr.Value.AsInt64())
			statusFound = true
		}
		if string(attr.Key) == "dingo.chain.instance" {
			require.Equal(t, "preview", attr.Value.AsString())
			chainFound = true
		}
	}
	require.True(t, routeFound)
	require.True(t, statusFound)
	require.True(t, chainFound)
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	armed bool
}

func (w *deadlineRecorder) SetWriteDeadline(time.Time) error {
	w.armed = true
	return nil
}

func TestHandlerUsesUnmatchedRouteForUnknownPath(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/", http.NotFound)
	req := httptest.NewRequest(http.MethodGet, "/secret/value", nil)
	require.Equal(t, "/unmatched", route(mux, req))
	req = httptest.NewRequest(http.MethodGet, "/secret//value", nil)
	require.Equal(t, "/unmatched", route(mux, req))
	require.Equal(t, "_OTHER", methodName("USER-METHOD"))
}

func TestHandlerForwardsFlushError(t *testing.T) {
	flushErr := errors.New("client disconnected")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stream", func(w http.ResponseWriter, _ *http.Request) {
		require.ErrorIs(t, http.NewResponseController(w).Flush(), flushErr)
	})
	response := &flushErrorRecorder{
		ResponseRecorder: httptest.NewRecorder(),
		err:              flushErr,
	}
	Handler(mux, mux, "test-api").ServeHTTP(
		response, httptest.NewRequest(http.MethodGet, "/stream", nil),
	)
}

type flushErrorRecorder struct {
	*httptest.ResponseRecorder
	err error
}

func (w *flushErrorRecorder) FlushError() error { return w.err }

func TestHandlerMarksPanicAsError(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		require.NoError(t, provider.Shutdown(context.Background()))
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /panic", func(http.ResponseWriter, *http.Request) {
		panic("handler failed")
	})
	require.PanicsWithValue(t, "handler failed", func() {
		Handler(mux, mux, "test-api").ServeHTTP(
			httptest.NewRecorder(),
			httptest.NewRequest(http.MethodGet, "/panic", nil),
		)
	})
	spans := recorder.Ended()
	require.Len(t, spans, 1)
	require.Equal(t, codes.Error, spans[0].Status().Code)
}
