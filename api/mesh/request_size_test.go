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
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// repeatingBody serves prefix followed by n copies of fill and counts the
// bytes handed to its reader.
type repeatingBody struct {
	prefix io.Reader
	fill   byte
	n      int64
	served int64
}

func newRepeatingBody(prefix string, fill byte, n int64) *repeatingBody {
	return &repeatingBody{prefix: strings.NewReader(prefix), fill: fill, n: n}
}

func (b *repeatingBody) Read(p []byte) (int, error) {
	if b.prefix != nil {
		n, err := b.prefix.Read(p)
		b.served += int64(n)
		if err == io.EOF {
			b.prefix = nil
			err = nil
		}
		return n, err
	}
	if b.n <= 0 {
		return 0, io.EOF
	}
	n := min(int64(len(p)), b.n)
	copy(p[:n], bytes.Repeat([]byte{b.fill}, int(n)))
	b.n -= n
	b.served += n
	return int(n), nil
}

func (b *repeatingBody) Close() error { return nil }

func postBody(h http.Handler, path string, body io.ReadCloser) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, body)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func networkRequestJSON(t *testing.T) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"network_identifier": testNetworkID(),
	})
	require.NoError(t, err)
	return string(raw)
}

// tailBytes is a trailing value far larger than any unrejected read.
const tailBytes = 1 << 20

func TestDecodeRequestRejectsTrailingValueWithoutReadingIt(t *testing.T) {
	t.Parallel()
	h := newTestHandler(t, newTestDeps())
	body := newRepeatingBody(
		networkRequestJSON(t)+` "`, 'a', tailBytes,
	)

	rec := postBody(h, "/network/list", body)

	requireMeshError(
		t, rec, ErrInvalidRequest, http.StatusInternalServerError,
	)
	require.Less(
		t, body.served, int64(64<<10),
		"trailing value was read instead of rejected at its first byte",
	)
}

func TestDecodeRequestRejectionReadsOnlyOneByteBeyondWhitespace(t *testing.T) {
	t.Parallel()
	h := newTestHandler(t, newTestDeps())
	prefix := networkRequestJSON(t) + strings.Repeat(" ", 2000)
	body := newRepeatingBody(prefix, 'a', tailBytes)

	rec := postBody(h, "/network/list", body)

	requireMeshError(
		t, rec, ErrInvalidRequest, http.StatusInternalServerError,
	)
	require.LessOrEqual(
		t, body.served, int64(len(prefix))+1,
		"bytes past the first rejected byte were read",
	)
}

func TestDecodeRequestAcceptsTrailingWhitespace(t *testing.T) {
	t.Parallel()
	h := newTestHandler(t, newTestDeps())

	rec := postBody(
		h, "/network/list",
		io.NopCloser(strings.NewReader(networkRequestJSON(t)+" \r\n\t ")),
	)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}

func TestDecodeRequestBodyLimit(t *testing.T) {
	t.Parallel()
	const limit = 4096
	submitPrefix := `{"network_identifier":{"blockchain":"cardano","network":"` +
		testNetwork + `"},"signed_transaction":"`
	t.Run("unset admits a large body", func(t *testing.T) {
		t.Parallel()
		h := newTestHandler(t, newTestDeps())
		body := newRepeatingBody(submitPrefix, '0', 8*limit)

		rec := postBody(h, "/construction/submit", body)

		// The body is read in full and refused as an undecodable
		// transaction, not as an oversized request.
		got := requireMeshError(
			t, rec, ErrInvalidRequest, http.StatusInternalServerError,
		)
		require.Contains(t, got.Details["error"], "unexpected EOF")
		require.Greater(t, body.served, int64(8*limit))
	})
	t.Run("set refuses an oversized body", func(t *testing.T) {
		t.Parallel()
		deps := newTestDeps()
		h := newTestHandler(t, deps, func(c *ServerConfig) {
			c.MaxRequestBodyBytes = limit
		})
		body := newRepeatingBody(submitPrefix, '0', 8*limit)

		rec := postBody(h, "/construction/submit", body)

		got := requireMeshError(
			t, rec, ErrInvalidRequest, http.StatusInternalServerError,
		)
		require.Contains(t, got.Details["error"], "request body too large")
		require.LessOrEqual(t, body.served, int64(limit)+1)
		require.Empty(t, deps.mempool.submissions())
	})
}

// legitimateRequestBytes bounds the largest request the derivation of
// DefaultMaxRequestBodyBytes allows: 6 MiB of asset operations.
const legitimateRequestBytes = 6 << 20

func TestDefaultBodyLimitAdmitsLegitimateRequestAndRefusesOver(t *testing.T) {
	t.Parallel()
	submitPrefix := `{"network_identifier":{"blockchain":"cardano","network":"` +
		testNetwork + `"},"signed_transaction":"`
	require.Greater(t, DefaultMaxRequestBodyBytes, int64(legitimateRequestBytes))
	newHandler := func(deps *testDeps, limit int64) http.Handler {
		return newTestHandler(t, deps, func(c *ServerConfig) {
			c.MaxRequestBodyBytes = limit
		})
	}

	t.Run("legitimate request is read in full", func(t *testing.T) {
		t.Parallel()
		h := newHandler(newTestDeps(), providerDefaults().MaxRequestBodyBytes)
		body := newRepeatingBody(submitPrefix, '0', legitimateRequestBytes)

		rec := postBody(h, "/construction/submit", body)

		got := requireMeshError(
			t, rec, ErrInvalidRequest, http.StatusInternalServerError,
		)
		require.NotContains(t, got.Details["error"], "request body too large")
		require.Greater(t, body.served, int64(legitimateRequestBytes))
	})
	t.Run("one byte over the default is refused", func(t *testing.T) {
		t.Parallel()
		limit := providerDefaults().MaxRequestBodyBytes
		h := newHandler(newTestDeps(), limit)
		body := newRepeatingBody(submitPrefix, '0', limit)

		rec := postBody(h, "/construction/submit", body)

		got := requireMeshError(
			t, rec, ErrInvalidRequest, http.StatusInternalServerError,
		)
		require.Contains(t, got.Details["error"], "request body too large")
		require.LessOrEqual(t, body.served, limit+1)
	})
	t.Run("limit larger than the default applies", func(t *testing.T) {
		t.Parallel()
		limit := DefaultMaxRequestBodyBytes + 4096
		h := newHandler(newTestDeps(), limit)
		body := newRepeatingBody(submitPrefix, '0', DefaultMaxRequestBodyBytes)

		rec := postBody(h, "/construction/submit", body)

		got := requireMeshError(
			t, rec, ErrInvalidRequest, http.StatusInternalServerError,
		)
		require.NotContains(t, got.Details["error"], "request body too large")
	})
}

// txSizeLimitedLedger reports a current MaxTxSize, as the node's ledger does.
type txSizeLimitedLedger struct {
	*fakeLedgerState
	maxTxSize uint
}

func (l txSizeLimitedLedger) CurrentTxSizeLimit() (uint, uint, bool) {
	return 6, l.maxTxSize, true
}

func TestSubmitRefusesBodyBeyondMaxTxSizeBeforeDecoding(t *testing.T) {
	t.Parallel()
	const maxTxSize = 16384
	submitPrefix := `{"network_identifier":{"blockchain":"cardano","network":"` +
		testNetwork + `"},"signed_transaction":"`
	newHandler := func(deps *testDeps) http.Handler {
		return newTestHandler(t, deps, func(c *ServerConfig) {
			c.LedgerState = txSizeLimitedLedger{deps.ledger, maxTxSize}
			c.MaxRequestBodyBytes = providerDefaults().MaxRequestBodyBytes
		})
	}

	t.Run("far beyond the limit is refused unread", func(t *testing.T) {
		t.Parallel()
		deps := newTestDeps()
		body := newRepeatingBody(submitPrefix, '0', 1<<20)

		rec := postBody(newHandler(deps), "/construction/submit", body)

		got := requireMeshError(
			t, rec, ErrInvalidRequest, http.StatusInternalServerError,
		)
		require.Contains(t, got.Details["error"], "request body too large")
		require.Less(t, body.served, int64(128<<10))
		require.Empty(t, deps.mempool.submissions())
	})
	t.Run("just over the limit reaches the size check", func(t *testing.T) {
		t.Parallel()
		deps := newTestDeps()
		// One byte over MaxTxSize as hex, closed so the body is complete.
		body := newRepeatingBody(
			submitPrefix+strings.Repeat("00", maxTxSize+1)+`"}`, 0, 0,
		)

		rec := postBody(newHandler(deps), "/construction/submit", body)

		require.NotContains(t, rec.Body.String(), "request body too large")
		require.Equal(
			t, int64(len(submitPrefix)+2*(maxTxSize+1)+2), body.served,
		)
	})
}
