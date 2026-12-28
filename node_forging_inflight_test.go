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

package dingo

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// newInFlightTestBlock builds a wire-decodable Conway block with a chosen
// issuer and VRF output, so the Praos select view read from its header is
// real.
func newInFlightTestBlock(
	t *testing.T,
	blockNumber, slot uint64,
	prevHash lcommon.Blake2b256,
	issuerSeed, vrfSeed byte,
) gledger.Block {
	t.Helper()
	fill := func(n int, seed byte) []byte {
		return bytes.Repeat([]byte{seed}, n)
	}
	emptyTxsCbor, err := cbor.Encode([]conway.ConwayTransactionBody{})
	require.NoError(t, err)
	emptyWitsCbor, err := cbor.Encode([]conway.ConwayTransactionWitnessSet{})
	require.NoError(t, err)
	emptyAuxCbor, err := cbor.Encode(lcommon.TransactionMetadataSet{})
	require.NoError(t, err)
	emptyInvalidCbor, err := cbor.Encode([]uint{})
	require.NoError(t, err)
	var issuer lcommon.IssuerVkey
	copy(issuer[:], fill(32, issuerSeed))
	block := &conway.ConwayBlock{
		BlockHeader: &conway.ConwayBlockHeader{
			BabbageBlockHeader: babbage.BabbageBlockHeader{
				Body: babbage.BabbageBlockHeaderBody{
					BlockNumber: blockNumber,
					Slot:        slot,
					PrevHash:    prevHash,
					IssuerVkey:  issuer,
					VrfKey:      fill(32, issuerSeed),
					VrfResult: lcommon.VrfResult{
						Output: fill(64, vrfSeed),
						Proof:  fill(80, vrfSeed),
					},
					BlockBodySize: uint64(
						len(emptyTxsCbor) + len(emptyWitsCbor) +
							len(emptyAuxCbor) + len(emptyInvalidCbor),
					),
					BlockBodyHash: fixtures.ComputeBlockBodyHash(
						emptyTxsCbor,
						emptyWitsCbor,
						emptyAuxCbor,
						emptyInvalidCbor,
					),
					OpCert: babbage.BabbageOpCert{
						HotVkey:   fill(32, issuerSeed),
						Signature: fill(64, issuerSeed),
					},
					ProtoVersion: babbage.BabbageProtoVersion{Major: 9},
				},
				Signature: fill(448, issuerSeed),
			},
		},
	}
	blockCbor, err := cbor.Encode(block)
	require.NoError(t, err)
	decoded, err := conway.NewConwayBlockFromCbor(blockCbor)
	require.NoError(t, err)
	return decoded
}

// TestBlockBroadcasterInFlightPeerSelection forges a block while one peer
// block at the same height is in flight, then delivers the peer body after
// local admission was decided. Chain selection, not arrival order, picks the
// block that ends up selected: the block with the lower VRF output is the tip
// whichever of the two is the local one, and the other block does not
// displace it.
func TestBlockBroadcasterInFlightPeerSelection(t *testing.T) {
	t.Parallel()
	const (
		parentSlot  = uint64(1)
		siblingSlot = uint64(5)
		winningVRF  = byte(0x10)
		losingVRF   = byte(0x20)
	)
	cases := []struct {
		name      string
		peerVRF   byte
		localVRF  byte
		wantAdmit bool
	}{
		{"peer wins the tiebreak", winningVRF, losingVRF, false},
		{"local wins the tiebreak", losingVRF, winningVRF, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			parents, err := fixtures.GenerateConwayChain(
				0,
				lcommon.Blake2b256{},
				parentSlot,
				1,
				1,
			)
			require.NoError(t, err)
			parent := parents[0]
			peer := newInFlightTestBlock(
				t, 1, siblingSlot, parent.Hash(), 0xA1, tc.peerVRF,
			)
			local := newInFlightTestBlock(
				t, 1, siblingSlot, parent.Hash(), 0xB2, tc.localVRF,
			)
			cm, err := chain.NewManager(ctx, nil, nil)
			require.NoError(t, err)
			c := cm.PrimaryChain()
			require.NoError(t, c.AddBlock(ctx, parent, nil))
			require.NoError(t, c.AddVerifiedBlockHeader(ctx, peer.Header()))
			broadcaster := &blockBroadcaster{
				chain:     c,
				logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
				consensus: nodeconsensus.NewPraosProvider(),
			}

			addErr := broadcaster.AddBlock(ctx, local, local.Cbor())
			bodyErr := c.AddBlockWithPoint(
				ctx,
				peer,
				ocommon.NewPoint(peer.SlotNumber(), peer.Hash().Bytes()),
				nil,
			)

			winner := local
			if !tc.wantAdmit {
				winner = peer
				require.ErrorIs(t, addErr, chain.ErrBlockAddNotAdmitted)
				require.ErrorIs(t, addErr, forging.ErrForgedBlockLostSelection)
				require.NoError(t, bodyErr)
			} else {
				require.NoError(t, addErr)
				var notFit chain.BlockNotFitChainTipError
				require.True(
					t,
					errors.As(bodyErr, &notFit),
					"peer body after local admission: %v",
					bodyErr,
				)
			}
			require.Equal(t, winner.Hash().Bytes(), c.Tip().Point.Hash)
			require.Equal(t, 0, c.HeaderCount())
		})
	}
}
