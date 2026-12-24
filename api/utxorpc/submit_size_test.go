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
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/query/queryconnect"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit/submitconnect"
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

// TestEvalTxChecksSizeBeforeDecode mirrors the submit check: an oversized,
// undecodable transaction is refused for its size, not its encoding.
func TestEvalTxChecksSizeBeforeDecode(t *testing.T) {
	t.Parallel()
	u := NewUtxorpc(UtxorpcConfig{
		Logger:  discardLogger(),
		Mempool: sizeRefusingMempool{newBoundsRecordingMempool(0)},
	})
	srv := &submitServiceServer{utxorpc: u}

	_, err := srv.EvalTx(
		context.Background(),
		connect.NewRequest(&submit.EvalTxRequest{
			Tx: &submit.AnyChainTx{
				Type: &submit.AnyChainTx_Raw{Raw: []byte{0x84, 0xff}},
			},
		}),
	)

	var sizeErr shelley.MaxTxSizeUtxoError
	require.ErrorAs(t, err, &sizeErr)
}

// TestRequestBodyLimit sends a message through the real routes. With a limit
// set, Connect refuses it while reading, before the handler sees the decoded
// message; unset, the message reaches the handler.
func TestRequestBodyLimit(t *testing.T) {
	t.Parallel()
	const size = 8192
	send := func(t *testing.T, limit int, opts ...connect.ClientOption) error {
		t.Helper()
		u := NewUtxorpc(UtxorpcConfig{
			Logger:         discardLogger(),
			Mempool:        newBoundsRecordingMempool(0),
			MaxRequestBody: limit,
		})
		srv := httptest.NewServer(u.newServeMux())
		t.Cleanup(srv.Close)
		cli := submitconnect.NewSubmitServiceClient(
			srv.Client(), srv.URL, opts...,
		)
		_, err := cli.SubmitTx(
			context.Background(),
			connect.NewRequest(&submit.SubmitTxRequest{
				Tx: &submit.AnyChainTx{
					Type: &submit.AnyChainTx_Raw{Raw: make([]byte, size)},
				},
			}),
		)
		return err
	}

	t.Run("unset reaches the handler", func(t *testing.T) {
		t.Parallel()
		err := send(t, 0)
		require.Error(t, err)
		require.NotEqual(t, connect.CodeResourceExhausted, connect.CodeOf(err), err)
		require.Contains(t, err.Error(), "failed decoding tx")
	})
	t.Run("set refuses before the handler", func(t *testing.T) {
		t.Parallel()
		err := send(t, size/2)
		require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err), err)
	})
	// The zero-filled message compresses far below the limit, so only a
	// bound on the decompressed size refuses it.
	t.Run("set bounds the decompressed size", func(t *testing.T) {
		t.Parallel()
		err := send(t, size/2, connect.WithSendGzip())
		require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err), err)
	})
}

// legitimateReadUtxosKeys is the largest ReadUtxos key list the derivation of
// DefaultMaxRequestBody covers: far more than the 455 UTxOs one transaction
// can spend.
const legitimateReadUtxosKeys = 100000

func TestDefaultRequestBodyLimit(t *testing.T) {
	t.Parallel()
	limit := providerDefaultMaxRequestBody(t)
	require.Equal(t, DefaultMaxRequestBody, limit)

	t.Run("legitimate ReadUtxos reaches the handler", func(t *testing.T) {
		t.Parallel()
		// MaxUtxoKeys refuses the list in the handler, which proves the
		// whole message was decoded.
		u := NewUtxorpc(UtxorpcConfig{
			Logger:         discardLogger(),
			MaxRequestBody: limit,
			MaxUtxoKeys:    1,
		})
		srv := httptest.NewServer(u.newServeMux())
		t.Cleanup(srv.Close)
		keys := make([]*query.TxoRef, legitimateReadUtxosKeys)
		for i := range keys {
			keys[i] = &query.TxoRef{Hash: make([]byte, 32), Index: uint32(i)}
		}

		_, err := queryconnect.NewQueryServiceClient(
			srv.Client(), srv.URL,
		).ReadUtxos(
			context.Background(),
			connect.NewRequest(&query.ReadUtxosRequest{Keys: keys}),
		)

		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err), err)
		require.Contains(t, err.Error(), "too many UTxO keys")
	})
	t.Run("oversized message is refused", func(t *testing.T) {
		t.Parallel()
		u := NewUtxorpc(UtxorpcConfig{
			Logger:         discardLogger(),
			Mempool:        newBoundsRecordingMempool(0),
			MaxRequestBody: limit,
		})
		srv := httptest.NewServer(u.newServeMux())
		t.Cleanup(srv.Close)

		_, err := submitconnect.NewSubmitServiceClient(
			srv.Client(), srv.URL,
		).SubmitTx(
			context.Background(),
			connect.NewRequest(&submit.SubmitTxRequest{
				Tx: &submit.AnyChainTx{Type: &submit.AnyChainTx_Raw{
					Raw: make([]byte, limit),
				}},
			}),
		)

		require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err), err)
	})
}
