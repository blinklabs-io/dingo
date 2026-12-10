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
	"context"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
)

// sizeRefusingMempool refuses every submission at the size check that runs
// before the server's own decode.
type sizeRefusingMempool struct {
	*boundsRecordingMempool
}

func (sizeRefusingMempool) CheckSubmittedTxSize([]byte) error {
	return shelley.MaxTxSizeUtxoError{TxSize: 20000, MaxTxSize: 16384}
}

// TestSubmitTxChecksSizeBeforeDecode submits bytes that are both oversized and
// undecodable: the size refusal must win, since determining the transaction
// type already runs the era decoders.
func TestSubmitTxChecksSizeBeforeDecode(t *testing.T) {
	t.Parallel()
	u := NewUtxorpc(UtxorpcConfig{
		Logger:  discardLogger(),
		Mempool: sizeRefusingMempool{newBoundsRecordingMempool(0)},
	})
	srv := &submitServiceServer{utxorpc: u}

	_, err := srv.SubmitTx(
		context.Background(),
		connect.NewRequest(&submit.SubmitTxRequest{
			Tx: &submit.AnyChainTx{
				Type: &submit.AnyChainTx_Raw{Raw: []byte{0x84, 0xff}},
			},
		}),
	)

	var sizeErr shelley.MaxTxSizeUtxoError
	require.ErrorAs(t, err, &sizeErr)
}
