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

package ledger

import (
	"bytes"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/stretchr/testify/require"
)

func TestLiveUtxoMatchesAnyAsset(t *testing.T) {
	t.Parallel()
	policy := func(b byte) []byte {
		return bytes.Repeat([]byte{b}, lcommon.Blake2b224Size)
	}
	multi := lcommon.NewMultiAsset[lcommon.MultiAssetTypeOutput](
		map[lcommon.Blake2b224]map[cbor.ByteString]*big.Int{
			lcommon.NewBlake2b224(policy(0xaa)): {
				cbor.NewByteString([]byte("one")): big.NewInt(1),
			},
		},
	)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x01}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	raw, err := cbor.Encode(&mary.MaryTransactionOutput{
		OutputAddress: addr,
		OutputAmount: mary.MaryTransactionOutputValue{
			Amount: 1_000_000, Assets: &multi,
		},
	})
	require.NoError(t, err)
	u := &models.Utxo{Cbor: raw}
	for _, test := range []struct {
		name string
		any  []models.UtxoAssetPattern
		want bool
	}{
		{name: "no patterns", want: true},
		{
			name: "held policy among others",
			any: []models.UtxoAssetPattern{
				{PolicyID: policy(0xbb)}, {PolicyID: policy(0xaa)},
			},
			want: true,
		},
		{
			name: "held name",
			any:  []models.UtxoAssetPattern{{PolicyID: policy(0xaa), Name: []byte("one")}},
			want: true,
		},
		{
			name: "other name",
			any:  []models.UtxoAssetPattern{{PolicyID: policy(0xaa), Name: []byte("two")}},
		},
		{
			name: "other policy",
			any:  []models.UtxoAssetPattern{{PolicyID: policy(0xbb)}},
		},
		{
			name: "held name under any policy",
			any:  []models.UtxoAssetPattern{{Name: []byte("one")}},
			want: true,
		},
		{
			name: "other name under any policy",
			any:  []models.UtxoAssetPattern{{Name: []byte("two")}},
		},
		{
			name: "any asset",
			any:  []models.UtxoAssetPattern{{}},
			want: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := liveUtxoMatches(u, &models.UtxoWithOrderingQuery{
				MatchAllAddresses: true, AnyAsset: test.any,
			})
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}
}
