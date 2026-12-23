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
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/dingo/plugin"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
)

func (n *Node) startOgmiosAPI() (bool, error) {
	const capability = plugin.CapabilityAPIOgmios
	selection, port, err := n.apiPluginSelection(capability)
	if err != nil {
		return false, err
	}
	if !n.apiProviderEnabled(capability, selection, port) {
		return false, nil
	}
	deps := ogmios.ProviderDependencies{
		Host:               n.config.bindAddr,
		Logger:             n.config.logger,
		CORSAllowedOrigins: n.config.corsAllowedOrigins,
		Listen:             n.config.apiListenerFactory,
		NetworkMagic:       n.config.networkMagic,
	}
	// Typed nils would reach the API as non-nil interfaces.
	if n.mempool != nil {
		deps.Mempool = n.mempool
	}
	if n.ledgerState != nil {
		deps.Ledger = ogmiosLedger{state: n.ledgerState}
		deps.Chain = ogmiosChain{
			state:           n.ledgerState,
			byronEpochSlots: ogmiosByronEpochSlots(n.config.cardanoNodeConfig),
		}
		deps.LedgerState = ogmiosLedgerStates{
			backend:  ogmiosLedgerViews{state: n.ledgerState},
			lifetime: n.config.LocalStateQueryViewMaxLifetimeDuration(),
		}
	}
	if n.config.cardanoNodeConfig != nil {
		deps.Genesis = n.config.cardanoNodeConfig
	}
	if n.mempool != nil && n.ledgerState != nil && n.eventBus != nil {
		deps.MempoolMonitor = ogmiosMempool{
			mempool: n.mempool,
			tip:     n.ledgerState.Tip,
			events:  n.eventBus,
		}
	}
	if err := plugin.ResolveProvider(
		n.ctx, n.pluginHost, capability, selection.Provider, selection.Config,
		deps,
	); err != nil {
		return false, fmt.Errorf("start ogmios API: %w", err)
	}
	return true, nil
}

// ogmiosLedger adapts the ledger state to the Ogmios evaluation dependency.
type ogmiosLedger struct {
	state *ledger.LedgerState
}

func (l ogmiosLedger) CurrentEra() (uint, error) {
	return l.state.CurrentEraID(), nil
}

func (l ogmiosLedger) EvaluateTxWithUtxosContext(
	ctx context.Context,
	tx lcommon.Transaction,
	additional []lcommon.Utxo,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	return l.state.EvaluateTxWithUtxosContext(ctx, tx, additional)
}

func (l ogmiosLedger) Output(
	_ context.Context,
	input lcommon.TransactionInput,
) (lcommon.TransactionOutput, error) {
	utxo, err := l.state.UtxoByRef(input.Id().Bytes(), input.Index())
	if err != nil {
		return nil, err
	}
	return utxo.Decode()
}

// ogmiosMempool adapts the mempool to Ogmios transaction monitoring.
type ogmiosMempool struct {
	mempool interface {
		Transactions() []mempool.MempoolTransaction
		CapacityBytes() int64
	}
	tip    func() ochainsync.Tip
	events *event.EventBus
}

var errOgmiosMempoolNoChangeFeed = errors.New(
	"mempool change events unavailable",
)

// MempoolSnapshot reads the transactions between two reads of the tip, so the
// slot it reports is the one the transactions were validated for.
func (m ogmiosMempool) MempoolSnapshot(
	ctx context.Context,
) (ogmios.MempoolSnapshot, error) {
	for {
		if err := ctx.Err(); err != nil {
			return ogmios.MempoolSnapshot{}, err
		}
		before := m.tip().Point
		pending := m.mempool.Transactions()
		after := m.tip().Point
		if before.Slot != after.Slot ||
			!slices.Equal(before.Hash, after.Hash) {
			continue
		}
		capacity := m.mempool.CapacityBytes()
		snapshot := ogmios.MempoolSnapshot{
			Slot:          mempoolSlot(after.Slot, after.Hash),
			CapacityBytes: uint64(max(capacity, 0)),
			Transactions:  make([]ogmios.MempoolTransaction, len(pending)),
		}
		for i, tx := range pending {
			snapshot.Transactions[i] = ogmios.MempoolTransaction{
				ID:   tx.Hash,
				Type: tx.Type,
				CBOR: tx.Cbor,
			}
		}
		return snapshot, nil
	}
}

// mempoolSlot is the slot the mempool validates transactions for: the slot
// after the ledger tip, or 0 at the origin.
func mempoolSlot(tipSlot uint64, tipHash []byte) uint64 {
	if len(tipHash) == 0 {
		return 0
	}
	return tipSlot + 1
}

// AwaitMempoolChange subscribes before comparing, so a change between the
// comparison and the wait still wakes it.
func (m ogmiosMempool) AwaitMempoolChange(
	ctx context.Context,
	held ogmios.MempoolSnapshot,
) (ogmios.MempoolSnapshot, error) {
	wake := make(chan struct{}, 1)
	signal := func(event.Event) {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	for _, eventType := range []event.EventType{
		mempool.AddTransactionEventType,
		mempool.RemoveTransactionEventType,
		ledger.TipEventType,
	} {
		subID := m.events.SubscribeFunc(eventType, signal)
		if subID == 0 {
			return ogmios.MempoolSnapshot{}, errOgmiosMempoolNoChangeFeed
		}
		defer m.events.Unsubscribe(eventType, subID)
	}
	for {
		current, err := m.MempoolSnapshot(ctx)
		if err != nil {
			return ogmios.MempoolSnapshot{}, err
		}
		if !sameMempoolSnapshot(held, current) {
			return current, nil
		}
		select {
		case <-ctx.Done():
			return ogmios.MempoolSnapshot{}, ctx.Err()
		case <-wake:
		}
	}
}

func sameMempoolSnapshot(a, b ogmios.MempoolSnapshot) bool {
	return a.Slot == b.Slot && slices.EqualFunc(
		a.Transactions,
		b.Transactions,
		func(x, y ogmios.MempoolTransaction) bool { return x.ID == y.ID },
	)
}

// ogmiosByronEpochSlots is the Byron epoch length of a network, 10 * k from
// its Byron genesis, or zero when it has none.
func ogmiosByronEpochSlots(cfg *cardano.CardanoNodeConfig) uint64 {
	if cfg == nil || cfg.ByronGenesis() == nil {
		return 0
	}
	k := cfg.ByronGenesis().ProtocolConsts.K
	if k <= 0 {
		return 0
	}
	return uint64(k) * 10
}
