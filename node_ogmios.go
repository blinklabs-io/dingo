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
	"fmt"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/plugin"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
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
	}
	// Typed nils would reach the API as non-nil interfaces.
	if n.mempool != nil {
		deps.Mempool = n.mempool
	}
	if n.ledgerState != nil {
		deps.Ledger = ogmiosLedger{state: n.ledgerState}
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
