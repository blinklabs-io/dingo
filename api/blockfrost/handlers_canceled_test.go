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

package blockfrost

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// A client that disconnects cancels the request context; the read it
// interrupted is not a server failure, so the handler writes no 500 body.
func TestHandlersWriteNoErrorOnRequestCancellation(t *testing.T) {
	t.Parallel()

	const poolID = "pool1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq8a7a2d"
	canceled := fmt.Errorf("read: %w", context.Canceled)
	tests := []struct {
		name string
		node *mockNode
		call func(*Blockfrost, http.ResponseWriter, *http.Request)
		req  func() *http.Request
	}{
		{
			name: "epoch params",
			node: &mockNode{epochParamsErr: canceled},
			call: (*Blockfrost).handleEpochParams,
			req: func() *http.Request {
				r := httptest.NewRequest(
					http.MethodGet, "/api/v0/epochs/5/parameters", nil,
				)
				r.SetPathValue("number", "5")
				return r
			},
		},
		{
			name: "pool metadata",
			node: &mockNode{poolMetadataErr: canceled},
			call: (*Blockfrost).handlePoolMetadata,
			req: func() *http.Request {
				r := httptest.NewRequest(
					http.MethodGet, "/api/v0/pools/"+poolID+"/metadata", nil,
				)
				r.SetPathValue("pool_id", poolID)
				return r
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := newTestBlockfrost(tc.node)
			w := httptest.NewRecorder()
			tc.call(b, w, tc.req())
			require.NotEqual(t, http.StatusInternalServerError, w.Code,
				"body: %s", w.Body.String())
			require.Empty(t, w.Body.String())
		})
	}
}
