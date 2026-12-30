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

package eras

import (
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// TestValidateTxWithoutLedgerStateIsRejected checks that the Conway and
// Dijkstra validators refuse a transaction validated with no ledger state
// rather than run rules that read it.
func TestValidateTxWithoutLedgerStateIsRejected(t *testing.T) {
	t.Parallel()
	conwayTx := &conway.ConwayTransaction{}
	var conwayErr, dijkstraErr error
	require.NotPanics(t, func() {
		conwayErr = ValidateTxConway(
			conwayTx, 0, nil, &conway.ConwayProtocolParameters{},
		)
	})
	require.ErrorIs(t, conwayErr, ErrNilLedgerState)
	dijkstraTx := &dijkstra.DijkstraTransaction{}
	require.NotPanics(t, func() {
		dijkstraErr = ValidateTxDijkstra(
			dijkstraTx, 0, nil, &dijkstra.DijkstraProtocolParameters{},
		)
	})
	require.ErrorIs(t, dijkstraErr, ErrNilLedgerState)
}
