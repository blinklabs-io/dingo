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

package ledger

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
)

func exUnitsTestConwayTx(
	t *testing.T,
	units lcommon.ExUnits,
) gledger.Transaction {
	t.Helper()
	tx := &conway.ConwayTransaction{TxIsValid: true}
	tx.WitnessSet.WsRedeemers = conway.ConwayRedeemers{
		Redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
			{Tag: lcommon.RedeemerTagMint, Index: 0}: {
				Data:    lcommon.Datum{Data: data.NewConstr(0)},
				ExUnits: units,
			},
		},
	}
	raw, err := cbor.Encode(tx)
	require.NoError(t, err)
	decoded, err := gledger.NewTransactionFromCbor(
		uint(conway.EraIdConway), raw,
	)
	require.NoError(t, err)
	return decoded
}

func exUnitsTestLedger(t *testing.T) *LedgerState {
	t.Helper()
	ls := &LedgerState{
		currentEra: eraDesc(t, eras.Eras, conway.EraIdConway),
		currentPParams: &conway.ConwayProtocolParameters{
			MaxTxExUnits: lcommon.ExUnits{
				Memory: 16_500_000,
				Steps:  10_000_000_000,
			},
		},
	}
	ls.publishSnapshotsLocked()
	return ls
}

// The node's mempool rejects a transaction whose declared execution units
// exceed the per-transaction maximum before any other ledger rule, with that
// failure alone.
func TestLedgerStateCheckTxExUnitsRejectsOverLimit(t *testing.T) {
	t.Parallel()

	ls := exUnitsTestLedger(t)
	tx := exUnitsTestConwayTx(
		t, lcommon.ExUnits{Memory: 17_000_000, Steps: 1_000_000},
	)
	err := ls.CheckTxExUnits(conway.EraIdConway, tx)
	var exErr alonzo.ExUnitsTooBigUtxoError
	require.ErrorAs(t, err, &exErr)
	require.Equal(t,
		lcommon.ExUnits{Memory: 17_000_000, Steps: 1_000_000},
		exErr.TotalExUnits,
	)
	require.Equal(t,
		lcommon.ExUnits{Memory: 16_500_000, Steps: 10_000_000_000},
		exErr.MaxTxExUnits,
	)
}

func TestLedgerStateCheckTxExUnitsAcceptsAtLimit(t *testing.T) {
	t.Parallel()

	ls := exUnitsTestLedger(t)
	tx := exUnitsTestConwayTx(
		t, lcommon.ExUnits{Memory: 16_500_000, Steps: 10_000_000_000},
	)
	require.NoError(t, ls.CheckTxExUnits(conway.EraIdConway, tx))
}

// Whenever the ledger would not reach its ExUnitsTooBigUTxO rule with the
// current parameters, the early check passes the transaction on.
func TestLedgerStateCheckTxExUnitsDefersWhenLedgerSkipsRule(t *testing.T) {
	t.Parallel()

	over := exUnitsTestConwayTx(
		t, lcommon.ExUnits{Memory: 17_000_000, Steps: 1_000_000},
	)

	// A wrong-era submission reaches the ledger's typed era mismatch.
	ls := exUnitsTestLedger(t)
	require.NoError(t, ls.CheckTxExUnits(babbage.EraIdBabbage, over))

	// Unknown parameters.
	conwayEra := eraDesc(t, eras.Eras, conway.EraIdConway)
	ls = &LedgerState{currentEra: conwayEra}
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.CheckTxExUnits(conway.EraIdConway, over))

	// Typed-nil parameters of the era's own type.
	ls = &LedgerState{
		currentEra:     conwayEra,
		currentPParams: (*conway.ConwayProtocolParameters)(nil),
	}
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.CheckTxExUnits(conway.EraIdConway, over))

	// Parameters of another era's type fail Conway validation first.
	ls = &LedgerState{
		currentEra: conwayEra,
		currentPParams: &babbage.BabbageProtocolParameters{
			MaxTxExUnits: lcommon.ExUnits{Memory: 1, Steps: 1},
		},
	}
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.CheckTxExUnits(conway.EraIdConway, over))

	// An era without a ValidateTxFunc accepts every transaction.
	bare := conwayEra
	bare.ValidateTxFunc = nil
	ls = &LedgerState{
		activeEras: []eras.EraDesc{bare},
		currentEra: bare,
		currentPParams: &conway.ConwayProtocolParameters{
			MaxTxExUnits: lcommon.ExUnits{Memory: 1, Steps: 1},
		},
	}
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.CheckTxExUnits(conway.EraIdConway, over))

	// Configured Dijkstra validation skipping accepts every Dijkstra
	// transaction.
	dpp := &dijkstra.DijkstraProtocolParameters{}
	dpp.MaxTxExUnits = lcommon.ExUnits{Memory: 1, Steps: 1}
	active := eras.ActiveEras(true)
	ls = &LedgerState{
		activeEras:     active,
		currentEra:     eraDesc(t, active, dijkstra.EraIdDijkstra),
		currentPParams: dpp,
		config:         LedgerStateConfig{SkipDijkstraTxValidation: true},
	}
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.CheckTxExUnits(dijkstra.EraIdDijkstra, over))

	// Typed-nil Dijkstra parameters.
	ls = &LedgerState{
		activeEras:     active,
		currentEra:     eraDesc(t, active, dijkstra.EraIdDijkstra),
		currentPParams: (*dijkstra.DijkstraProtocolParameters)(nil),
	}
	ls.publishSnapshotsLocked()
	require.NoError(t, ls.CheckTxExUnits(dijkstra.EraIdDijkstra, over))
}

// The per-transaction reference-script limit is Conway's fixed value, and in
// Dijkstra the protocol parameter; any case the ledger would not reach its
// rule with reports no limit.
func TestLedgerStateMaxRefScriptSizePerTx(t *testing.T) {
	t.Parallel()

	ls := exUnitsTestLedger(t)
	limit, ok := ls.MaxRefScriptSizePerTx(conway.EraIdConway)
	require.True(t, ok)
	require.Equal(t, conway.MaxRefScriptSizePerTx, limit)
	_, ok = ls.MaxRefScriptSizePerTx(babbage.EraIdBabbage)
	require.False(t, ok, "wrong-era submission")

	conwayEra := eraDesc(t, eras.Eras, conway.EraIdConway)
	ls = &LedgerState{
		currentEra:     conwayEra,
		currentPParams: (*conway.ConwayProtocolParameters)(nil),
	}
	ls.publishSnapshotsLocked()
	_, ok = ls.MaxRefScriptSizePerTx(conway.EraIdConway)
	require.False(t, ok, "typed-nil parameters")

	dpp := &dijkstra.DijkstraProtocolParameters{}
	dpp.MaxRefScriptSizePerTx = 300_000
	active := eras.ActiveEras(true)
	ls = &LedgerState{
		activeEras:     active,
		currentEra:     eraDesc(t, active, dijkstra.EraIdDijkstra),
		currentPParams: dpp,
	}
	ls.publishSnapshotsLocked()
	limit, ok = ls.MaxRefScriptSizePerTx(dijkstra.EraIdDijkstra)
	require.True(t, ok)
	require.Equal(t, uint64(300_000), limit)

	ls = &LedgerState{
		activeEras:     active,
		currentEra:     eraDesc(t, active, dijkstra.EraIdDijkstra),
		currentPParams: dpp,
		config:         LedgerStateConfig{SkipDijkstraTxValidation: true},
	}
	ls.publishSnapshotsLocked()
	_, ok = ls.MaxRefScriptSizePerTx(dijkstra.EraIdDijkstra)
	require.False(t, ok, "skipped Dijkstra validation")

	// The tip on the epoch's last slot: the session validates with the next
	// epoch's parameters, which the published state does not know.
	ls = &LedgerState{
		activeEras:     active,
		currentEra:     eraDesc(t, active, dijkstra.EraIdDijkstra),
		currentPParams: dpp,
		currentEpoch: models.Epoch{
			EpochId: 3, StartSlot: 300, LengthInSlots: 100,
		},
	}
	ls.currentTip.Point = ocommon.NewPoint(398, bytes.Repeat([]byte{0x01}, 32))
	ls.publishSnapshotsLocked()
	_, ok = ls.MaxRefScriptSizePerTx(dijkstra.EraIdDijkstra)
	require.True(t, ok, "the next slot stays in the epoch")
	ls.currentTip.Point = ocommon.NewPoint(399, bytes.Repeat([]byte{0x01}, 32))
	ls.publishSnapshotsLocked()
	_, ok = ls.MaxRefScriptSizePerTx(dijkstra.EraIdDijkstra)
	require.False(t, ok, "the next slot opens an epoch")
}
