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

package eras_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// vrfFreeContribution is the per-block nonce contribution of a header with no
// VRF output, written independently of the production helper.
func vrfFreeContribution(slot uint64) []byte {
	input := []byte("dingo/tachys-vrffree-nonce/v1")
	input = binary.BigEndian.AppendUint64(input, slot)
	h := lcommon.Blake2b256Hash(input)
	return h[:]
}

func foldTwo(t *testing.T, prev, contribution []byte) []byte {
	t.Helper()
	h := lcommon.Blake2b256Hash(append(bytes.Clone(prev), contribution...))
	return h[:]
}

func vrfFreeBlocks(slot uint64, output []byte) map[string]struct {
	block ledger.Block
	fn    func(*cardano.CardanoNodeConfig, []byte, ledger.Block) ([]byte, error)
} {
	body := babbage.BabbageBlockHeaderBody{
		Slot:      slot,
		VrfResult: lcommon.VrfResult{Output: output},
	}
	return map[string]struct {
		block ledger.Block
		fn    func(*cardano.CardanoNodeConfig, []byte, ledger.Block) ([]byte, error)
	}{
		"babbage": {
			block: &babbage.BabbageBlock{
				BlockHeader: &babbage.BabbageBlockHeader{Body: body},
			},
			fn: eras.CalculateEtaVBabbage,
		},
		"conway": {
			block: &conway.ConwayBlock{
				BlockHeader: &conway.ConwayBlockHeader{
					BabbageBlockHeader: babbage.BabbageBlockHeader{Body: body},
				},
			},
			fn: eras.CalculateEtaVConway,
		},
		"dijkstra": {
			block: &dijkstra.DijkstraBlock{
				BlockHeader: &dijkstra.DijkstraBlockHeader{
					BabbageBlockHeader: babbage.BabbageBlockHeader{Body: body},
				},
			},
			fn: eras.CalculateEtaVDijkstra,
		},
	}
}

// A header with no VRF output contributes a value bound to its slot alone, so
// the rolling nonce is a deterministic function of the slots that have blocks.
func TestCalculateEtaVWithoutVRFOutputBindsTheSlot(t *testing.T) {
	t.Parallel()
	cfg := &cardano.CardanoNodeConfig{
		ShelleyGenesisHash: hex.EncodeToString(bytes.Repeat([]byte{0x11}, 32)),
	}
	prev := bytes.Repeat([]byte{0x33}, 32)
	for name, tc := range vrfFreeBlocks(77, []byte{}) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := tc.fn(cfg, prev, tc.block)
			require.NoError(t, err)
			require.Equal(t, foldTwo(t, prev, vrfFreeContribution(77)), got)

			other := vrfFreeBlocks(78, []byte{})[name]
			gotOther, err := other.fn(cfg, prev, other.block)
			require.NoError(t, err)
			require.NotEqual(t, got, gotOther)
		})
	}
}

// A header that carries a VRF output keeps the Praos contribution: the
// substitute is not reachable from a header with a certificate.
func TestCalculateEtaVWithVRFOutputIsUnchanged(t *testing.T) {
	t.Parallel()
	cfg := &cardano.CardanoNodeConfig{
		ShelleyGenesisHash: hex.EncodeToString(bytes.Repeat([]byte{0x11}, 32)),
	}
	prev := bytes.Repeat([]byte{0x33}, 32)
	output := bytes.Repeat([]byte{0x42}, 64)
	tagged := append([]byte{'N'}, output...)
	ext := lcommon.Blake2b256Hash(tagged)
	praos := lcommon.Blake2b256Hash(ext[:])
	for name, tc := range vrfFreeBlocks(77, output) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := tc.fn(cfg, prev, tc.block)
			require.NoError(t, err)
			require.Equal(t, foldTwo(t, prev, praos[:]), got)
		})
	}
}

// Nodes that see the same slots reach the same rolling nonce, and a node that
// rolls back to an earlier nonce and follows a different branch does not
// disturb the nonce it rolled back from.
func TestVRFFreeNonceEvolutionIsDeterministicAcrossRollback(t *testing.T) {
	t.Parallel()
	cfg := &cardano.CardanoNodeConfig{
		ShelleyGenesisHash: hex.EncodeToString(bytes.Repeat([]byte{0x11}, 32)),
	}
	fold := func(state []byte, slots ...uint64) []byte {
		t.Helper()
		for _, slot := range slots {
			tc := vrfFreeBlocks(slot, []byte{})["dijkstra"]
			next, err := tc.fn(cfg, state, tc.block)
			require.NoError(t, err)
			state = next
		}
		return state
	}
	genesis := bytes.Repeat([]byte{0x55}, 32)

	nodeA := fold(genesis, 5, 6, 7)
	nodeB := fold(genesis, 5, 6, 7)
	require.Equal(t, nodeA, nodeB)

	atSix := fold(genesis, 5, 6)
	saved := bytes.Clone(atSix)
	fork := fold(atSix, 8)
	require.NotEqual(t, nodeA, fork)
	require.Equal(t, saved, atSix, "folding must not modify its input")
	require.Equal(t, nodeA, fold(atSix, 7), "rollback and replay agree")
}
