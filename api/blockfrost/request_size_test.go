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
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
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

func TestTransactionSubmitOversizedBodyIsNotLoggedAsError(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	b := newBodyLimitedBlockfrost(bodyLimit, &stubSubmitter{})
	b.logger = slog.New(slog.NewTextHandler(
		&logs, &slog.HandlerOptions{Level: slog.LevelInfo},
	))
	req := httptest.NewRequest(
		http.MethodPost, "/api/v0/tx/submit",
		&zeroBody{remaining: 8 * bodyLimit},
	)
	req.Header.Set("Content-Type", "application/cbor")
	rec := httptest.NewRecorder()

	b.handleTransactionSubmit(rec, req)

	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	require.Empty(t, logs.String(), "client-caused rejection logged at Info or above")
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

// largestAdditionalUtxo returns the largest additionalUtxoSet entry a mainnet
// output can produce, as far as JSON size goes: as many assets as the ledger's
// compact value representation admits, with one-byte names so that every
// asset key repeats its policy ID, and an inline datum filling the rest of an
// output a 16384 byte transaction can create. The entry must parse, and its
// output must respect maxValSize and fit such a transaction.
func largestAdditionalUtxo(t *testing.T) []byte {
	t.Helper()
	assets := map[string]uint64{}
	for p := range 6 {
		policy := hex.EncodeToString(bytes.Repeat([]byte{byte(p + 1)}, 28))
		assets[policy] = 1
		for name := range 246 {
			assets[policy+"."+hex.EncodeToString([]byte{byte(name)})] = 1
		}
	}
	chunks := make([][]byte, 165)
	for i := range chunks {
		chunks[i] = bytes.Repeat([]byte{0xab}, 64)
	}
	datum, err := cbor.Encode(chunks)
	require.NoError(t, err)
	addr, err := lcommon.NewAddressFromBytes(
		append([]byte{0x01}, bytes.Repeat([]byte{0xcd}, 56)...),
	)
	require.NoError(t, err)
	entry, err := json.Marshal([]any{
		map[string]any{"txId": strings.Repeat("ef", 32), "index": 0},
		map[string]any{
			"address": addr.String(),
			"value":   map[string]any{"coins": 1000000, "assets": assets},
			"datum":   hex.EncodeToString(datum),
		},
	})
	require.NoError(t, err)

	utxo, err := parseAdditionalUtxo(entry)
	require.NoError(t, err)
	value, err := cbor.Encode(mary.MaryTransactionOutputValue{
		Amount: utxo.Output.Amount().Uint64(),
		Assets: utxo.Output.Assets(),
	})
	require.NoError(t, err)
	require.LessOrEqual(t, len(value), 5000, "value exceeds maxValSize")
	require.LessOrEqual(
		t, len(utxo.Output.Cbor()), 16000,
		"output does not fit a 16384 byte transaction",
	)
	return entry
}

func TestDefaultBodyLimitAdmitsLegitimateEvaluationAndRefusesOver(t *testing.T) {
	t.Parallel()
	limit := DefaultProviderConfig().MaxRequestBodyBytes
	require.Equal(t, DefaultMaxRequestBodyBytes, limit)
	// A 16384 byte transaction as hex and 455 of the largest UTxOs, each
	// followed by a comma.
	legitimateEvaluationBytes := 2*16384 + 455*(len(largestAdditionalUtxo(t))+1)
	require.Greater(t, limit, int64(legitimateEvaluationBytes))

	t.Run("legitimate evaluation is read", func(t *testing.T) {
		t.Parallel()
		b := newBodyLimitedBlockfrost(limit, &stubSubmitter{})
		body := &zeroBody{remaining: int64(legitimateEvaluationBytes)}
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
