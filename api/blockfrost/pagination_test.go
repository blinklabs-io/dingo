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
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func FuzzParsePaginationStrict(f *testing.F) {
	f.Add("")
	f.Add("count=25&page=3&order=DESC")
	f.Add("count=0&page=0&order=ASC")
	f.Add("count=101&page=-1&order=desc")
	f.Add("count=abc&page=1&order=asc")

	f.Fuzz(func(t *testing.T, rawQuery string) {
		if len(rawQuery) > 16*1024 {
			t.Skip("query input is too large for fast fuzzing")
		}

		req := &http.Request{URL: &url.URL{RawQuery: rawQuery}}
		params, message := ParsePaginationStrict(req)
		if message != "" {
			return
		}
		if params.Count < 1 || params.Count > MaxPaginationCount {
			t.Fatalf("count = %d, want 1..%d", params.Count, MaxPaginationCount)
		}
		if params.Page < 1 || params.Page > MaxPaginationPage {
			t.Fatalf("page = %d, want 1..%d", params.Page, MaxPaginationPage)
		}
		if params.Order != PaginationOrderAsc &&
			params.Order != PaginationOrderDesc {
			t.Fatalf("order = %q, want asc or desc", params.Order)
		}
	})
}

func TestPaginationOffset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		params     PaginationParams
		wantOffset int
		wantOK     bool
	}{
		{
			name:       "first page",
			params:     PaginationParams{Page: 1, Count: 100},
			wantOffset: 0,
			wantOK:     true,
		},
		{
			name:       "third page",
			params:     PaginationParams{Page: 3, Count: 25},
			wantOffset: 50,
			wantOK:     true,
		},
		{
			name: "max page and count does not overflow",
			params: PaginationParams{
				Page:  MaxPaginationPage,
				Count: MaxPaginationCount,
			},
			wantOffset: (MaxPaginationPage - 1) * MaxPaginationCount,
			wantOK:     true,
		},
		{
			name:   "zero page is invalid",
			params: PaginationParams{Page: 0, Count: 100},
			wantOK: false,
		},
		{
			name:   "zero count is invalid",
			params: PaginationParams{Page: 1, Count: 0},
			wantOK: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			offset, ok := paginationOffset(test.params)
			assert.Equal(t, test.wantOK, ok)
			if test.wantOK {
				assert.Equal(t, test.wantOffset, offset)
			}
		})
	}
}

func TestSetPaginationHeaders(t *testing.T) {
	t.Parallel()

	recorder := httptest.NewRecorder()
	SetPaginationHeaders(
		recorder,
		250,
		PaginationParams{Count: 100, Page: 1, Order: "asc"},
	)
	assert.Equal(
		t,
		"250",
		recorder.Header().Get("X-Pagination-Count-Total"),
	)
	assert.Equal(
		t,
		"3",
		recorder.Header().Get("X-Pagination-Page-Total"),
	)
}

func TestSetPaginationHeadersZeroTotals(t *testing.T) {
	t.Parallel()

	recorder := httptest.NewRecorder()
	SetPaginationHeaders(
		recorder,
		-1,
		PaginationParams{Count: 0, Page: 1, Order: "asc"},
	)
	assert.Equal(
		t,
		"0",
		recorder.Header().Get("X-Pagination-Count-Total"),
	)
	assert.Equal(
		t,
		"0",
		recorder.Header().Get("X-Pagination-Page-Total"),
	)
}

// strictPaginationMessages maps each invalid pagination query to the message
// hosted Blockfrost answers it with.
var strictPaginationMessages = map[string]string{
	"count=0":                           "querystring/count must be >= 1",
	"count=-1":                          "querystring/count must be >= 1",
	"count=101":                         "querystring/count must be <= 100",
	"count=abc":                         "querystring/count must be integer",
	"page=0":                            "querystring/page must be >= 1",
	"page=-1":                           "querystring/page must be >= 1",
	"page=21474837":                     "querystring/page must be <= 21474836",
	"page=" + strconv.Itoa(math.MaxInt): "querystring/page must be <= 21474836",
	"page=abc":                          "querystring/page must be integer",
	"order=sideways":                    "querystring/order must be equal to one of the allowed values",
}

// errorMessage decodes an error response body and returns its message. The
// JSON encoder escapes < and > in messages such as "querystring/count must be
// <= 100", so a raw substring match on the body does not find them.
func errorMessage(t *testing.T, body string) string {
	t.Helper()
	var resp ErrorResponse
	require.NoError(t, json.Unmarshal([]byte(body), &resp))
	return resp.Message
}
