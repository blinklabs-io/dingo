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
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestDatabaseSpansJoinRequestSpan(t *testing.T) {
	// Not t.Parallel: replaces the process-wide tracer provider.
	recorder := testutil.RecordSpans(t)
	fx := newAdapterFixture(
		t, dbtest.IndexerOptions{TracingEnabled: true},
	)

	_, err := fx.raw.Exec(`
INSERT INTO epoch (epoch_id, start_slot, length_in_slots, slot_length, era_id, nonce)
VALUES (?, ?, ?, ?, ?, ?)`,
		210, 210*432000, 432000, 1000, shelley.EraIdShelley,
		make([]byte, 32),
	)
	require.NoError(t, err)
	pparamsCbor, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		A0:               rat(3, 10),
		Rho:              rat(3, 1000),
		Tau:              rat(2, 10),
		Decentralization: rat(1, 1),
		ExtraEntropy:     common.Nonce{Type: common.NonceTypeNeutral},
		ProtocolMajor:    2,
	})
	require.NoError(t, err)
	_, err = fx.raw.Exec(`
INSERT INTO pparams (cbor, added_slot, epoch, era_id)
VALUES (?, ?, ?, ?)`,
		pparamsCbor, 210*432000, 210, shelley.EraIdShelley,
	)
	require.NoError(t, err)

	poolKeyHash := make([]byte, 28)
	poolKeyHash[0] = 1
	result, err := fx.raw.Exec(
		`INSERT INTO pool (pool_key_hash) VALUES (?)`, poolKeyHash,
	)
	require.NoError(t, err)
	poolRowID, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = fx.raw.Exec(`
INSERT INTO pool_registration (
    pool_id, pool_key_hash, metadata_url, metadata_hash, added_slot
) VALUES (?, ?, ?, ?, ?)`,
		poolRowID, poolKeyHash, "https://example.com/pool.json",
		make([]byte, 32), 1,
	)
	require.NoError(t, err)

	server := New(BlockfrostConfig{}, fx.adapter, nil)

	testCases := []struct {
		name string
		path string
		span string
		// tables are read by the route and must appear in its statements.
		tables []string
	}{
		{
			name:   "epoch parameters",
			path:   "/api/v0/epochs/210/parameters",
			span:   "GET /api/v0/epochs/{number}/parameters",
			tables: []string{"epoch", "pparams"},
		},
		{
			name: "pool metadata",
			path: "/api/v0/pools/" + hex.EncodeToString(poolKeyHash) +
				"/metadata",
			span:   "GET /api/v0/pools/{pool_id}/metadata",
			tables: []string{"pool_registration", "offchain_metadata"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Not t.Parallel: shares the parent's span recorder.
			before := len(recorder.Ended())
			response := httptest.NewRecorder()
			server.handler().ServeHTTP(response,
				httptest.NewRequest(http.MethodGet, tc.path, nil),
			)
			require.Equal(
				t, http.StatusOK, response.Code, response.Body.String(),
			)

			spans := recorder.Ended()[before:]
			var request trace.SpanContext
			for _, span := range spans {
				if span.Name() == tc.span {
					request = span.SpanContext()
				}
			}
			require.True(t, request.IsValid(), "request span not recorded")

			var statements []string
			for _, span := range spans {
				for _, kv := range span.Attributes() {
					if string(kv.Key) != "db.query.text" {
						continue
					}
					statements = append(statements, kv.Value.AsString())
					require.Equal(t,
						request.SpanID(), span.Parent().SpanID(),
						kv.Value.AsString())
				}
			}
			for _, table := range tc.tables {
				require.Contains(t,
					strings.Join(statements, "\n"), table,
					"no statement span joined the request trace")
			}
		})
	}
}
