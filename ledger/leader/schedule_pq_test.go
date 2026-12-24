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

package leader

import (
	"bytes"
	"context"
	"math/big"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/consensus"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/pqcrypto"
	"github.com/stretchr/testify/require"
)

func TestCalculateSchedulePQMatchesLaVLeaderRule(t *testing.T) {
	t.Parallel()
	cfg := &pqcrypto.Config{Enabled: true}
	copy(cfg.VRFSeed[:], bytes.Repeat([]byte{0x42}, 32))
	seed := bytes.Repeat([]byte{0x33}, pqcrypto.VRFSeedSize)
	nonce := bytes.Repeat([]byte{0x44}, 32)
	coeff := big.NewRat(1, 2)
	const slots = 12

	var vrfSeed [pqcrypto.VRFSeedSize]byte
	copy(vrfSeed[:], seed)
	signer, err := consensus.NewPQVRFSigner(cfg, vrfSeed)
	require.NoError(t, err)
	var want []uint64
	for slot := range uint64(slots) {
		result, err := consensus.IsSlotLeaderPQ(
			slot, nonce, 1, 1, coeff, signer,
		)
		require.NoError(t, err)
		if result.Eligible {
			want = append(want, slot)
		}
	}
	require.NotEmpty(t, want)
	require.Less(t, len(want), slots)

	calc := &Calculator{ActiveSlotCoeffRat: coeff, PQ: cfg}
	schedule, err := calc.CalculateSchedule(
		context.Background(),
		0,
		EpochSlotRange{StartSlot: 0, SlotCount: slots},
		lcommon.PoolKeyHash{},
		seed,
		1,
		1,
		nonce,
		consensus.ConsensusModeCPraos,
	)
	require.NoError(t, err)
	got := schedule.LeaderSlotsSnapshot()
	slices.Sort(got)
	require.Equal(t, want, got)
}

func TestCalculateSchedulePQKeepsLeaderSlotProofs(t *testing.T) {
	t.Parallel()
	cfg := &pqcrypto.Config{Enabled: true}
	copy(cfg.VRFSeed[:], bytes.Repeat([]byte{0x42}, 32))
	seed := bytes.Repeat([]byte{0x33}, pqcrypto.VRFSeedSize)
	nonce := bytes.Repeat([]byte{0x44}, 32)
	const slots = 8

	calc := &Calculator{ActiveSlotCoeffRat: big.NewRat(1, 2), PQ: cfg}
	schedule, err := calc.CalculateSchedule(
		context.Background(),
		0,
		EpochSlotRange{StartSlot: 0, SlotCount: slots},
		lcommon.PoolKeyHash{},
		seed,
		1,
		1,
		nonce,
		consensus.ConsensusModeCPraos,
	)
	require.NoError(t, err)
	leaderSlots := schedule.LeaderSlotsSnapshot()
	require.NotEmpty(t, leaderSlots)

	var vrfSeed [pqcrypto.VRFSeedSize]byte
	copy(vrfSeed[:], seed)
	vkey, err := cfg.VRFParams().PublicKeyObject(vrfSeed)
	require.NoError(t, err)
	for slot := range uint64(slots) {
		input, err := vrfInputForMode(consensus.ConsensusModeCPraos, slot, nonce)
		require.NoError(t, err)
		proof, output, ok := schedule.PrecomputedVRF(slot, input)
		if !slices.Contains(leaderSlots, slot) {
			require.False(t, ok, "slot %d is not a leader slot", slot)
			continue
		}
		require.True(t, ok, "leader slot %d keeps its proof", slot)
		valid, err := cfg.VRFParams().Verify(vkey, input, output, proof)
		require.NoError(t, err)
		require.True(t, valid, "slot %d proof verifies", slot)
		_, _, ok = schedule.PrecomputedVRF(slot, []byte("other input"))
		require.False(t, ok, "a different VRF input is not served")
	}
}
