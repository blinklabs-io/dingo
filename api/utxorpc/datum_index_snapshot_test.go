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

package utxorpc

import (
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
)

// A rollback can invalidate the independent datum index while the ledger
// supplies an inline datum missing from that index.
func TestReadDataRefusesAnInvalidatedDatumIndex(t *testing.T) {
	t.Parallel()
	core, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	index, err := dbtest.NewIndexerDatabase(t, core, dbtest.IndexerOptions{})
	require.NoError(t, err)
	indexed := []byte{0x01}
	archive := testutil.NewPayloadArchive()
	index.Metadata().(types.PayloadResolverSetter).SetPayloadResolver(archive)
	require.NoError(t, index.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			txn.Metadata().(types.PayloadLocatorSetter).SetPayloadLocator(
				archive,
			)
			return index.SetDatum(indexed, 1, txn)
		},
	))
	inline := []byte{0x02}
	hash := lcommon.Blake2b256Hash(inline).Bytes()
	ledger := &datumFallbackLedger{datums: map[string]*models.Datum{
		string(hash): {Hash: hash, RawDatum: inline},
	}}
	ready := func(ReadinessKind) (bool, error) {
		return len(ledger.requested) == 0, nil
	}
	srv := newQuerySrv(NewFeatureLedgerQueryDatabase(
		ledger, index, true, false, ready,
	))
	resp, err := srv.ReadData(t.Context(), connect.NewRequest(
		&query.ReadDataRequest{Keys: [][]byte{
			lcommon.Blake2b256Hash(indexed).Bytes(), hash,
		}},
	))
	require.Equal(t, [][]byte{hash}, ledger.requested)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Nil(t, resp)
}
