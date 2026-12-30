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
	"strings"
	"unicode/utf8"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"go.opentelemetry.io/otel/attribute"
)

// A session owns the handlers and any protocol state they close over. A
// WebSocket uses one session for its lifetime. Each HTTP POST gets a new one,
// released with the response, so a stateful method over HTTP answers as on a
// fresh connection: Ogmios serves them the same way.
type session struct {
	methods map[string]rpcMethod
	// protocols names the mini-protocol of each method that has one. A
	// WebSocket connection answers each protocol's requests in order, and
	// different protocols' requests independently.
	protocols map[string]string
	release   func()
	// admit runs on a WebSocket's reader before a request joins its
	// protocol's queue; a fault answers the request at once, ahead of any
	// queued one, and the method does not run. finished runs when a request
	// admitted this way has been answered.
	admit    func(method string) *rpcError
	finished func(method string)
	// unrouted, when set, counts a request that names no method the session
	// serves or whose envelope or params do not decode.
	unrouted func()
}

// requestMethod returns the method a request names, or "" for a malformed
// request. It reads the key as resolve does: a struct field would also match
// "METHOD" and so route a request to a different lane than dispatch runs.
func requestMethod(body []byte) string {
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil {
		return ""
	}
	var method string
	if json.Unmarshal(fields["method"], &method) != nil {
		return ""
	}
	return method
}

// wellFormed reports whether body is a request dispatch would run: it names a
// known method and carries a valid envelope. It refuses what dispatch refuses
// before routing; json.Unmarshal alone would accept invalid UTF-8 by
// substituting U+FFFD.
func (s session) wellFormed(body []byte) bool {
	var fields map[string]json.RawMessage
	if !utf8.Valid(body) || json.Unmarshal(body, &fields) != nil ||
		fields == nil {
		return false
	}
	_, fault := s.resolve(fields)
	return fault == nil
}

// refuse answers a request with fault without running it.
func refuse(body []byte, method string, fault *rpcError) []byte {
	id := json.RawMessage("null")
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) == nil {
		if value, ok := fields["id"]; ok {
			id = value
		}
	}
	wire, _ := encodeResponse(
		envelope{JSONRPC: "2.0", Method: method, Error: fault}, id,
	)
	return wire
}

// Error lets a method's helpers return an rpcError through the error
// interface.
func (e *rpcError) Error() string { return e.Message }

type rpcMethod func(context.Context, json.RawMessage) (any, *rpcError)

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
	// unmatched marks a request Ogmios could not route to a method, such as
	// one whose params fail to decode. Its reply names no method.
	unmatched bool
}

type envelope struct {
	JSONRPC string    `json:"jsonrpc"`
	Method  string    `json:"method,omitempty"`
	Result  any       `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

func (s session) dispatch(ctx context.Context, body []byte) ([]byte, bool) {
	ctx, span := tracing.Start(
		ctx, "ogmios request", attribute.String("dingo.api", "ogmios"),
	)
	defer span.End()
	id := json.RawMessage("null")
	reply := envelope{JSONRPC: "2.0"}

	// Ogmios v7 accepts one object per message. Other JSON values, batch
	// arrays, and malformed JSON use the same Invalid Request envelope.
	var fields map[string]json.RawMessage
	if !utf8.Valid(body) || json.Unmarshal(body, &fields) != nil ||
		fields == nil {
		reply.Error = invalidRequest("must be a well-formed JSON object")
		s.countUnrouted()
		return encodeResponse(reply, id)
	}
	if value, ok := fields["id"]; ok {
		id = value
	}

	method, fault := s.resolve(fields)
	if fault != nil {
		reply.Error = fault
		s.countUnrouted()
		return encodeResponse(reply, id)
	}
	span.SetName("ogmios " + method)
	span.SetAttributes(attribute.String("rpc.method", method))
	reply.Method = method
	result, fault := s.methods[method](ctx, fields["params"])
	if fault != nil {
		if fault.unmatched {
			reply.Method = ""
			s.countUnrouted()
		}
		reply.Error = fault
		return encodeResponse(reply, id)
	}
	if result == nil {
		result = json.RawMessage("null")
	}
	reply.Result = result
	return encodeResponse(reply, id)
}

func (s session) countUnrouted() {
	if s.unrouted != nil {
		s.unrouted()
	}
}

func (s session) resolve(
	fields map[string]json.RawMessage,
) (string, *rpcError) {
	var method *string
	if json.Unmarshal(fields["method"], &method) != nil || method == nil {
		return "", invalidRequest(
			"field 'method' must be present and be a string",
		)
	}
	// Ogmios hands any method naming a ledger state or network query to its
	// query parser, which checks the envelope first and then answers an
	// unknown name itself (Ogmios/App/Protocol.hs, Ogmios/Data/Json/Query.hs).
	query := strings.Contains(*method, "queryLedgerState") ||
		strings.Contains(*method, "queryNetwork")
	if s.methods[*method] == nil && !query {
		return "", invalidRequest(
			"unknown method in 'method' (beware names are case-sensitive)",
		)
	}
	// Ogmios reads the version as an optional field, so null counts as absent.
	if raw, ok := fields["jsonrpc"]; !ok || string(raw) == "null" {
		return "", invalidRequest("missing required field 'jsonrpc'")
	}
	var version string
	if json.Unmarshal(fields["jsonrpc"], &version) != nil || version != "2.0" {
		return "", invalidRequest(
			"invalid value for field 'jsonrpc': should be '2.0'",
		)
	}
	if s.methods[*method] == nil {
		if !strings.HasPrefix(*method, "query") {
			return "", invalidRequest(
				"invalid value for field 'method': should be 'queryLedgerState'",
			)
		}
		return "", invalidRequest("Error in $.params: unknown query name")
	}
	return *method, nil
}

func invalidRequest(message string) *rpcError {
	return &rpcError{Code: -32600, Message: "Invalid request: " + message + "."}
}

func encodeResponse(reply envelope, id json.RawMessage) ([]byte, bool) {
	wire, err := json.Marshal(reply)
	if err != nil {
		wire = []byte(
			`{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"}}`,
		)
	}
	// A valid raw ID can contain escaped text, large numbers, and objects.
	// Append it after marshaling so the encoder cannot rewrite its bytes.
	wire = append(wire[:len(wire)-1], `,"id":`...)
	wire = append(wire, id...)
	return append(wire, '}'), err == nil && reply.Error == nil
}
