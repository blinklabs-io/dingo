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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/forging"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	cardanochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/stretchr/testify/require"
)

// observingPoolScheduler is one pool's leader scheduler that also observes
// slots, as leader.Election does.
type observingPoolScheduler struct {
	leaderSlot uint64
	observed   []uint64
}

func (s *observingPoolScheduler) Start(context.Context) error { return nil }
func (s *observingPoolScheduler) Stop() error                 { return nil }
func (s *observingPoolScheduler) ConsensusStateRestored()     {}

func (s *observingPoolScheduler) ShouldProduceBlock(slot uint64) bool {
	return slot == s.leaderSlot
}

func (s *observingPoolScheduler) NextLeaderSlot(from uint64) (uint64, bool) {
	return s.leaderSlot, from <= s.leaderSlot
}

func (s *observingPoolScheduler) ObserveSlot(slot uint64) {
	s.observed = append(s.observed, slot)
}

type unusedForgedBlockValidator struct{}

func (unusedForgedBlockValidator) ValidateForgedBlock(
	context.Context,
	lcommon.Block,
	[]byte,
) error {
	return nil
}

type unusedLedgerSource struct{}

func (unusedLedgerSource) SecurityParam() int { return 0 }

func (unusedLedgerSource) Tip() cardanochainsync.Tip            { return cardanochainsync.Tip{} }
func (unusedLedgerSource) ValidateTx(lcommon.Transaction) error { return nil }

type unusedNetworkSink struct{}

func (unusedNetworkSink) AddBlock(
	context.Context,
	lcommon.Block,
	[]byte,
) error {
	return nil
}

// The forger's consensus role answers from the pool's own schedule, which the
// node-wide role does not track, and passes each observed slot to it so the
// pool's missed-leader-slot accounting keeps working behind the neutral role.
func TestForgerConsensusRoleUsesThePoolScheduler(t *testing.T) {
	t.Parallel()
	scheduler := &observingPoolScheduler{leaderSlot: 42}
	n := &Node{}

	consensusRole, networkRole, ledgerRole, err := n.forgerChainRoles(
		scheduler,
		unusedForgedBlockValidator{},
		unusedNetworkSink{},
		unusedLedgerSource{},
	)
	require.NoError(t, err)
	require.NotNil(t, networkRole)
	require.NotNil(t, ledgerRole)

	require.True(t, consensusRole.ShouldProduceBlock(42))
	require.False(t, consensusRole.ShouldProduceBlock(43))
	next, ok := consensusRole.NextLeaderSlot(40)
	require.True(t, ok)
	require.Equal(t, uint64(42), next)

	observer, ok := consensusRole.(forging.SlotObserver)
	require.True(t, ok, "the forger's role must observe slots")
	observer.ObserveSlot(41)
	require.Equal(t, []uint64{41}, scheduler.observed)
}
