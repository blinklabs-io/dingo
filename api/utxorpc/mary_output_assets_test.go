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
	"bytes"
	"context"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/stretchr/testify/require"
	query "github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
)

// singleUtxoQueryDB answers every reference lookup with one stored output.
type singleUtxoQueryDB struct {
	*recordingQueryDB
	utxo models.Utxo
}

func (d singleUtxoQueryDB) UtxosByRefsBounded(
	context.Context, []models.UtxoId, int64,
) ([]models.Utxo, ochainsync.Tip, error) {
	return []models.Utxo{d.utxo}, d.tip, nil
}

// An array-encoded output with a multi-asset value decodes as a Mary output,
// so ReadUtxos returns its assets only when the Mary conversion keeps them.
func TestReadUtxosReturnsMaryOutputAssets(t *testing.T) {
	t.Parallel()
	txid := bytes.Repeat([]byte{0x31}, 32)
	db := singleUtxoQueryDB{
		recordingQueryDB: &recordingQueryDB{ready: map[indexerdb.Kind]bool{
			indexerdb.KindCurrent: true,
		}},
		utxo: models.Utxo{
			TxId: txid,
			Cbor: predicateTestOutput(t, predicateTestAddress(t, 0x41), 0x51),
		},
	}
	srv := newQuerySrv(db)
	read, err := srv.ReadUtxos(
		context.Background(),
		connect.NewRequest(&query.ReadUtxosRequest{
			Keys: []*query.TxoRef{{Hash: txid}},
		}),
	)
	require.NoError(t, err)
	require.Len(t, read.Msg.GetItems(), 1)
	assets := read.Msg.GetItems()[0].GetCardano().GetAssets()
	require.Len(t, assets, 1)
	require.Equal(
		t,
		bytes.Repeat([]byte{0x51}, lcommon.Blake2b224Size),
		assets[0].GetPolicyId(),
	)
	require.Len(t, assets[0].GetAssets(), 1)
	require.Equal(t, []byte("token"), assets[0].GetAssets()[0].GetName())
	require.Equal(t, int64(1), assets[0].GetAssets()[0].GetOutputCoin().GetInt())
}
