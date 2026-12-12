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
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// zeroBody serves n zero bytes and counts how many were read.
type zeroBody struct {
	remaining int64
	read      int64
}

func (z *zeroBody) Read(p []byte) (int, error) {
	if z.remaining <= 0 {
		return 0, io.EOF
	}
	n := min(int64(len(p)), z.remaining)
	clear(p[:n])
	z.remaining -= n
	z.read += n
	return int(n), nil
}

const bodyLimit = 1024

func newBodyLimitedBlockfrost(limit int64, submitter *stubSubmitter) *Blockfrost {
	return New(
		BlockfrostConfig{
			ListenAddress:       "127.0.0.1:0",
			MaxRequestBodyBytes: limit,
		},
		&NodeAdapter{submitter: submitter},
		slog.Default(),
	)
}

func TestTransactionSubmitBodyLimit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		limit      int64
		size       int64
		wantStatus int
		wantRead   func(int64) bool
	}{
		{
			name: "unset admits a large body", limit: 0, size: 8 * bodyLimit,
			wantStatus: http.StatusBadRequest,
			wantRead:   func(read int64) bool { return read == 8*bodyLimit },
		},
		{
			name: "over the limit", limit: bodyLimit, size: 8 * bodyLimit,
			wantStatus: http.StatusRequestEntityTooLarge,
			wantRead:   func(read int64) bool { return read <= bodyLimit+1 },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			submitter := &stubSubmitter{}
			b := newBodyLimitedBlockfrost(tc.limit, submitter)
			body := &zeroBody{remaining: tc.size}
			req := httptest.NewRequest(http.MethodPost, "/api/v0/tx/submit", body)
			req.Header.Set("Content-Type", "application/cbor")
			rec := httptest.NewRecorder()

			b.handleTransactionSubmit(rec, req)

			// A zero-filled body is not a transaction, so one that passes
			// the limit is refused as malformed.
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			require.Zero(t, submitter.calls)
			require.True(t, tc.wantRead(body.read), "read %d", body.read)
		})
	}
}

func TestReadEvaluationBodyLimit(t *testing.T) {
	t.Parallel()
	t.Run("unset admits a large body", func(t *testing.T) {
		t.Parallel()
		b := newBodyLimitedBlockfrost(0, &stubSubmitter{})
		body := &zeroBody{remaining: 8 * bodyLimit}
		req := httptest.NewRequest(http.MethodPost, "/api/v0/utils/txs/evaluate", body)
		rec := httptest.NewRecorder()

		got, ok := b.readEvaluationBody(rec, req)

		require.True(t, ok)
		require.Len(t, got, 8*bodyLimit)
	})
	t.Run("over the limit", func(t *testing.T) {
		t.Parallel()
		b := newBodyLimitedBlockfrost(bodyLimit, &stubSubmitter{})
		body := &zeroBody{remaining: 8 * bodyLimit}
		req := httptest.NewRequest(http.MethodPost, "/api/v0/utils/txs/evaluate", body)
		rec := httptest.NewRecorder()

		_, ok := b.readEvaluationBody(rec, req)

		require.False(t, ok)
		require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
		require.LessOrEqual(t, body.read, int64(bodyLimit)+1)
	})
}

// legitimateEvaluationBytes is the largest evaluation request the derivation
// of DefaultMaxRequestBodyBytes allows: a 16384 byte transaction as hex, 455
// UTxOs of 16 KiB of JSON each, and 200 KiB of reference scripts as hex.
const legitimateEvaluationBytes = 2*16384 + 455*16<<10 + 2*200<<10

func TestDefaultBodyLimitAdmitsLegitimateEvaluationAndRefusesOver(t *testing.T) {
	t.Parallel()
	limit := DefaultProviderConfig().MaxRequestBodyBytes
	require.Equal(t, DefaultMaxRequestBodyBytes, limit)
	require.Greater(t, limit, int64(legitimateEvaluationBytes))

	t.Run("legitimate evaluation is read", func(t *testing.T) {
		t.Parallel()
		b := newBodyLimitedBlockfrost(limit, &stubSubmitter{})
		body := &zeroBody{remaining: legitimateEvaluationBytes}
		req := httptest.NewRequest(http.MethodPost, "/api/v0/utils/txs/evaluate", body)
		rec := httptest.NewRecorder()

		got, ok := b.readEvaluationBody(rec, req)

		require.True(t, ok, rec.Body.String())
		require.Len(t, got, legitimateEvaluationBytes)
	})
	t.Run("one byte over the default is refused", func(t *testing.T) {
		t.Parallel()
		submitter := &stubSubmitter{}
		b := newBodyLimitedBlockfrost(limit, submitter)
		body := &zeroBody{remaining: limit + 1}
		req := httptest.NewRequest(http.MethodPost, "/api/v0/tx/submit", body)
		req.Header.Set("Content-Type", "application/cbor")
		rec := httptest.NewRecorder()

		b.handleTransactionSubmit(rec, req)

		require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
		require.Zero(t, submitter.calls)
		require.LessOrEqual(t, body.read, limit+1)
	})
}

func TestBodyLimitLargerThanDefaultApplies(t *testing.T) {
	t.Parallel()
	limit := DefaultMaxRequestBodyBytes + 1024
	b := newBodyLimitedBlockfrost(limit, &stubSubmitter{})
	body := &zeroBody{remaining: DefaultMaxRequestBodyBytes + 512}
	req := httptest.NewRequest(http.MethodPost, "/api/v0/utils/txs/evaluate", body)
	rec := httptest.NewRecorder()

	got, ok := b.readEvaluationBody(rec, req)

	require.True(t, ok, rec.Body.String())
	require.Len(t, got, int(DefaultMaxRequestBodyBytes+512))
}
