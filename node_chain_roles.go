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
	"errors"

	"github.com/blinklabs-io/dingo/chainselection"
	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/ledger/forging"
	sdkcardano "github.com/blinklabs-io/dingo/sdk/cardano"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	cardanochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

type nodeChainConsensusRole struct {
	node *Node
}

var _ sdkchain.Consensus = nodeChainConsensusRole{}

func (r nodeChainConsensusRole) Compare(a, b sdkchain.Tip) sdkchain.Comparison {
	return r.compareCardanoTips(toCardanoTip(a), toCardanoTip(b))
}

// compareCardanoTips compares two Cardano tips using the local Praos select
// views of each, as Compare does for neutral tips.
func (r nodeChainConsensusRole) compareCardanoTips(
	a, b cardanochainsync.Tip,
) sdkchain.Comparison {
	viewA, _ := r.node.selectorLocalTipPraosView(a)
	viewB, _ := r.node.selectorLocalTipPraosView(b)
	return r.compareCardano(a, b, viewA, viewB)
}

// CompareObservedTips retains the Cardano select views already collected by
// chain sync while the selector itself depends only on the SDK role.
func (r nodeChainConsensusRole) CompareObservedTips(
	a, b sdkchain.Tip,
	viewA, viewB chainselection.PraosTiebreakerView,
) sdkchain.Comparison {
	return r.compareCardano(toCardanoTip(a), toCardanoTip(b), viewA, viewB)
}

func (r nodeChainConsensusRole) compareCardano(
	a, b cardanochainsync.Tip,
	viewA, viewB chainselection.PraosTiebreakerView,
) sdkchain.Comparison {
	return sdkchain.Comparison(r.node.selectedConsensusProvider().CompareTips(
		a,
		b,
		viewA,
		viewB,
	))
}

func toCardanoTip(tip sdkchain.Tip) cardanochainsync.Tip {
	return cardanochainsync.Tip{
		Point: ocommon.Point{
			Slot: tip.Point.Slot,
			Hash: tip.Point.Hash,
		},
		BlockNumber: tip.BlockNumber,
	}
}

func (r nodeChainConsensusRole) ShouldProduceBlock(slot uint64) bool {
	ref := r.node.leaderSchedulerRef.Load()
	return ref != nil && ref.scheduler != nil &&
		ref.scheduler.ShouldProduceBlock(slot)
}

func (r nodeChainConsensusRole) NextLeaderSlot(fromSlot uint64) (uint64, bool) {
	ref := r.node.leaderSchedulerRef.Load()
	if ref == nil || ref.scheduler == nil {
		return 0, false
	}
	return ref.scheduler.NextLeaderSlot(fromSlot)
}

func (r nodeChainConsensusRole) ValidateForgedBlock(
	ctx context.Context,
	block sdkchain.Block,
) error {
	ls := r.node.wallClockLedger.Load()
	if ls == nil {
		return errors.New("ledger unavailable")
	}
	decoded, err := sdkcardano.BlockOf(block)
	if err != nil {
		return err
	}
	raw, err := block.Bytes()
	if err != nil {
		return err
	}
	return ls.ValidateForgedBlock(ctx, decoded, raw)
}

func (n *Node) configureChainLedgerRole() error {
	role, err := sdkcardano.NewLedgerRole(n.ledgerState)
	if err != nil {
		return err
	}
	return n.chainManager.SetLedgerRole(role)
}

// forgerConsensusRole is the consensus role one pool's forger consumes. It
// keeps the pool's own leader scheduler reachable for slot observation, which
// the neutral role does not carry.
type forgerConsensusRole struct {
	*sdkcardano.ConsensusRole
	scheduler nodeconsensus.LeaderScheduler
}

func (r forgerConsensusRole) ObserveSlot(slot uint64) {
	if observer, ok := r.scheduler.(forging.SlotObserver); ok {
		observer.ObserveSlot(slot)
	}
}

// forgerChainRoles builds the consensus, network and ledger roles for one
// pool's forger. The leader check comes from that pool's scheduler rather than
// the node-wide one, because each forged pool has its own schedule.
func (n *Node) forgerChainRoles(
	scheduler nodeconsensus.LeaderScheduler,
	validator sdkcardano.ForgedBlockValidator,
	broadcaster sdkcardano.NetworkSink,
	ledgerSource sdkcardano.LedgerSource,
) (sdkchain.Consensus, sdkchain.Network, sdkchain.Ledger, error) {
	consensusRole, err := sdkcardano.NewConsensusRole(
		scheduler,
		validator,
		nodeChainConsensusRole{node: n}.compareCardanoTips,
	)
	if err != nil {
		return nil, nil, nil, err
	}
	networkRole, err := sdkcardano.NewNetworkRole(broadcaster)
	if err != nil {
		return nil, nil, nil, err
	}
	ledgerRole, err := sdkcardano.NewLedgerRole(ledgerSource)
	if err != nil {
		return nil, nil, nil, err
	}
	return forgerConsensusRole{
		ConsensusRole: consensusRole,
		scheduler:     scheduler,
	}, networkRole, ledgerRole, nil
}
