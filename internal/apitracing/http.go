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

// Package apitracing instruments incoming API requests.
package apitracing

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"path"
	"strings"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// BaseContext carries node attribution into requests without making graceful
// shutdown cancel active requests before their handlers finish.
func BaseContext(ctx context.Context) func(net.Listener) context.Context {
	base := context.WithoutCancel(ctx)
	return func(net.Listener) context.Context { return base }
}

// Handler traces requests through handler using only registered route patterns
// for span names. Raw paths can contain addresses, hashes, and other user data.
func Handler(mux *http.ServeMux, handler http.Handler, service string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pattern := route(mux, r)
		method := methodName(r.Method)
		ctx := otel.GetTextMapPropagator().Extract(
			r.Context(), propagation.HeaderCarrier(r.Header),
		)
		ctx, span := tracing.StartWithOptions(
			ctx,
			method+" "+pattern,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", method),
				attribute.String("http.route", pattern),
				attribute.String("dingo.api", service),
			),
		)
		response := &responseWriter{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			recovered := recover()
			if recovered == nil || response.wroteHeader {
				span.SetAttributes(
					attribute.Int("http.response.status_code", response.status),
				)
			}
			if recovered != nil {
				span.SetStatus(codes.Error, "handler panic")
			} else if response.status >= http.StatusInternalServerError {
				span.SetStatus(codes.Error, http.StatusText(response.status))
			}
			span.End()
			if recovered != nil {
				panic(recovered)
			}
		}()
		handler.ServeHTTP(response, r.WithContext(ctx))
	})
}

type responseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *responseWriter) WriteHeader(status int) {
	if !w.wroteHeader &&
		(status >= http.StatusOK || status == http.StatusSwitchingProtocols) {
		w.status = status
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseWriter) Flush() {
	_ = w.FlushError()
}

func (w *responseWriter) FlushError() error {
	if !w.wroteHeader {
		w.wroteHeader = true
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffered, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil && !w.wroteHeader {
		w.status = http.StatusSwitchingProtocols
		w.wroteHeader = true
	}
	return conn, buffered, err
}

func route(mux *http.ServeMux, r *http.Request) string {
	clean := path.Clean(r.URL.Path)
	if clean != r.URL.Path && clean+"/" != r.URL.Path {
		return "/unmatched"
	}
	_, pattern := mux.Handler(r)
	if pattern == "" || (pattern == "/" && r.URL.Path != "/") {
		return "/unmatched"
	}
	if _, path, ok := strings.Cut(pattern, " "); ok {
		return path
	}
	return pattern
}

func methodName(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions,
		http.MethodTrace, http.MethodConnect:
		return method
	default:
		return "_OTHER"
	}
}
