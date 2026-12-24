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

package nodeadapter

import (
	"testing"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

const ogmiosTestAddress = "addr_test1qz66ue36465w2qq40005h2hadad6pnjht8mu6sgplsfj74qdjnshguewlx4ww0eet26y2pal4xpav5prcydf28cvxtjqx46x7f"

// ledgerUTxOReply is a UTxO query's reply as the ledger hands it over: the
// map of outputs, already encoded, in its one-element wrapper.
func ledgerUTxOReply(
	t *testing.T,
	outputs map[olocalstatequery.UtxoId]cbor.RawMessage,
) []any {
	t.Helper()
	enc, err := cbor.Encode(outputs)
	require.NoError(t, err)
	return []any{cbor.RawMessage(enc)}
}

func TestOgmiosUTxOAsksTheLedgerForTheSelection(t *testing.T) {
	t.Parallel()
	addr, err := lcommon.NewAddress(ogmiosTestAddress)
	require.NoError(t, err)
	raw, err := addr.Bytes()
	require.NoError(t, err)
	output, err := cbor.Encode([]any{raw, uint64(1_500_000)})
	require.NoError(t, err)
	var id lcommon.Blake2b256
	id[0] = 0xab
	reply := ledgerUTxOReply(t, map[olocalstatequery.UtxoId]cbor.RawMessage{
		{Hash: id, Idx: 3}: output,
	})
	for _, tc := range []struct {
		request ogmios.UTxORequest
		query   any
	}{
		{ogmios.UTxORequest{}, &olocalstatequery.ShelleyUtxoWholeQuery{}},
		{
			ogmios.UTxORequest{
				Selection: ogmios.UTxOByOutputReference,
				OutputReferences: []ogmios.OutputReference{
					{Transaction: id, Index: 3},
				},
			},
			&olocalstatequery.ShelleyUtxoByTxinQuery{
				TxIns: []shelley.ShelleyTransactionInput{
					{TxId: id, OutputIndex: 3},
				},
			},
		},
		{
			ogmios.UTxORequest{
				Selection: ogmios.UTxOByAddress,
				Addresses: []lcommon.Address{addr},
			},
			&olocalstatequery.ShelleyUtxoByAddressQuery{
				Addrs: []lcommon.Address{addr},
			},
		},
	} {
		state, backend := acquireTip(t, map[string]any{
			"era":  eras.BabbageEraDesc.Id,
			"utxo": reply,
		})
		utxos, err := state.UTxO(t.Context(), tc.request)
		require.NoError(t, err)
		require.Len(t, utxos, 1)
		require.Equal(t, ogmios.OutputReference{Transaction: id, Index: 3},
			utxos[0].OutputReference)
		require.Equal(t, ogmiosTestAddress, utxos[0].Output.Address().String())
		require.Equal(t, uint64(1_500_000), utxos[0].Output.Amount().Uint64())
		asked := backend.view(0).asked
		shelleyQuery := asked[len(asked)-1].(*olocalstatequery.BlockQuery).
			Query.(*olocalstatequery.ShelleyQuery)
		require.Equal(t, eras.BabbageEraDesc.Id, shelleyQuery.Era)
		require.Equal(t, tc.query, shelleyQuery.Query)
	}
}

// preEncodedReply stands for a reply the ledger hands over as finished CBOR,
// as it does the whole UTxO set.
type preEncodedReply []byte

func (r preEncodedReply) MarshalCBOR() ([]byte, error) { return r, nil }

func TestOgmiosUTxOReadsAPreEncodedWholeSet(t *testing.T) {
	t.Parallel()
	addr, err := lcommon.NewAddress(ogmiosTestAddress)
	require.NoError(t, err)
	raw, err := addr.Bytes()
	require.NoError(t, err)
	output, err := cbor.Encode([]any{raw, uint64(7)})
	require.NoError(t, err)
	var id lcommon.Blake2b256
	id[0] = 0xcd
	whole, err := cbor.Encode(ledgerUTxOReply(t,
		map[olocalstatequery.UtxoId]cbor.RawMessage{{Hash: id, Idx: 1}: output},
	))
	require.NoError(t, err)
	state, _ := acquireTip(t, map[string]any{
		"era":  eras.ConwayEraDesc.Id,
		"utxo": preEncodedReply(whole),
	})
	utxos, err := state.UTxO(t.Context(), ogmios.UTxORequest{})
	require.NoError(t, err)
	require.Len(t, utxos, 1)
	require.Equal(t, ogmios.OutputReference{Transaction: id, Index: 1},
		utxos[0].OutputReference)
	require.Equal(t, uint64(7), utxos[0].Output.Amount().Uint64())
}

func TestOgmiosUTxOIsUnavailableInByron(t *testing.T) {
	t.Parallel()
	state, backend := acquireTip(t, map[string]any{"era": eras.ByronEraDesc.Id})
	_, err := state.UTxO(t.Context(), ogmios.UTxORequest{})
	require.ErrorIs(t, err, ogmios.ErrLedgerUnavailableInEra)
	for _, asked := range backend.view(0).asked {
		require.NotEqual(t, "utxo", ogmiosQueryName(asked))
	}
}
