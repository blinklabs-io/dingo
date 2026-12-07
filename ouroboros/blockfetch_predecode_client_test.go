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

package ouroboros

import (
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/protocol"
	oblockfetch "github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestBlockfetchClientRefusesOversizedBlockBeforeDecode drives the real
// block-fetch client with Dingo's configuration. The header of the served
// block declares an empty body, so the block is oversized; the request must
// fail with Dingo's size error and the receive record must show the client's
// typed decoder never started on it.
func TestBlockfetchClientRefusesOversizedBlockBeforeDecode(t *testing.T) {
	t.Parallel()

	o := newMusashiOuroboros(t, nil)
	o.declaredBodySize = func([]byte) (uint64, bool) { return 0, true }
	blockRaw := readHexFixture(t, musashiType7BlockFixture)
	header, err := o.decodeChainsyncHeader(
		gledger.BlockTypeConway,
		readHexFixture(t, musashiType7HeaderFixture),
	)
	require.NoError(t, err)
	point := ocommon.NewPoint(header.SlotNumber(), header.Hash().Bytes())
	wrapped, err := cbor.Encode(oblockfetch.WrappedBlock{
		Type:     gledger.BlockTypeConway,
		RawBlock: cbor.RawMessage(blockRaw),
	})
	require.NoError(t, err)

	recorder, err := oblockfetch.NewReceiveRecorder(4)
	require.NoError(t, err)
	peer := newBlockfetchPeerWithOpts(
		t,
		append(
			o.blockfetchClientConnOpts(),
			oblockfetch.WithReceiveRecorder(recorder),
		)...,
	)

	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		if err := peer.readRequestRangeErr(); err != nil {
			t.Logf("block-fetch test peer stopped: %v", err)
			return
		}
		for _, msg := range []protocol.Message{
			oblockfetch.NewMsgStartBatch(),
			oblockfetch.NewMsgBlock(wrapped),
			oblockfetch.NewMsgBatchDone(),
		} {
			if err := peer.sendErr(msg); err != nil {
				t.Logf("block-fetch test peer stopped: %v", err)
				return
			}
		}
	}()
	defer func() { <-serverDone }()

	require.NoError(t, peer.client.GetBlockRange(point, point))
	require.ErrorContains(
		t,
		testutil.RequireReceive(
			t, peer.errChan, 5*time.Second,
			"the oversized block was not refused",
		),
		"exceeds",
	)
	records := recorder.Snapshot()
	require.Len(t, records, 1)
	require.Equal(t, oblockfetch.ReceiveFailureConsumer, records[0].Failure)
	require.True(t, records[0].HasBlockType)
	require.True(t, records[0].DecodeStartedAt.IsZero())
}
