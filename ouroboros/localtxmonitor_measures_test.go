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
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/mempool"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	olocaltxmonitor "github.com/blinklabs-io/gouroboros/protocol/localtxmonitor"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
)

// Preview's block limits when cardano-node 11.2.1 reported its mempool
// measures: a 90112-byte block body and 72000000 memory and 20000000000
// steps per block.
const (
	previewMaxBlockBodySize = 90112
	previewBlockExMemory    = 72_000_000
	previewBlockExSteps     = 20_000_000_000
	// previewBlockTxBytes is the transaction capacity of one block: the
	// body limit less the reference's fixed body overhead.
	previewBlockTxBytes = previewMaxBlockBodySize - 1024
)

func previewConwayPParams() *conway.ConwayProtocolParameters {
	return &conway.ConwayProtocolParameters{
		MaxBlockBodySize: previewMaxBlockBodySize,
		MaxBlockExUnits: lcommon.ExUnits{
			Memory: previewBlockExMemory,
			Steps:  previewBlockExSteps,
		},
	}
}

// TestLocaltxmonitorMeasuresCapacity proves the capacities follow the
// reference's computeMempoolCapacity: the mempool holds a whole number of
// blocks, the byte capacity rounded up to whole blocks of transaction bytes,
// and every measure's capacity is that many blocks' limit. A byte capacity of
// two blocks gives the capacities cardano-node reports on Preview by
// default.
func TestLocaltxmonitorMeasuresCapacity(t *testing.T) {
	t.Parallel()

	dijkstraPParams := &dijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters:         *previewConwayPParams(),
		MaxRefScriptSizePerBlock:         1 << 20,
		MaxEndorserBlockTxsSize:          10_000_000 - previewBlockTxBytes,
		MaxEndorserBlockExUnits:          lcommon.ExUnits{Memory: 3, Steps: 5},
		MaxRefScriptSizePerEndorserBlock: 7,
	}
	tests := []struct {
		name     string
		pparams  lcommon.ProtocolParameters
		capacity int64
		want     olocaltxmonitor.MempoolCapacity
	}{
		{
			name:     "conway two blocks",
			pparams:  previewConwayPParams(),
			capacity: 2 * previewBlockTxBytes,
			want: olocaltxmonitor.MempoolCapacity{
				ExUnitsMemory:         144_000_000,
				ExUnitsSteps:          40_000_000_000,
				ReferenceScriptsBytes: 2_097_152,
			},
		},
		{
			name:     "conway partial block rounds up",
			pparams:  previewConwayPParams(),
			capacity: 1024 * 1024,
			want: olocaltxmonitor.MempoolCapacity{
				ExUnitsMemory:         12 * previewBlockExMemory,
				ExUnitsSteps:          12 * previewBlockExSteps,
				ReferenceScriptsBytes: 12 * conway.MaxRefScriptSizePerBlock,
			},
		},
		{
			name:     "conway at least one block",
			pparams:  previewConwayPParams(),
			capacity: 1,
			want: olocaltxmonitor.MempoolCapacity{
				ExUnitsMemory:         previewBlockExMemory,
				ExUnitsSteps:          previewBlockExSteps,
				ReferenceScriptsBytes: conway.MaxRefScriptSizePerBlock,
			},
		},
		{
			name:     "dijkstra adds the endorser block closure",
			pparams:  dijkstraPParams,
			capacity: 20_000_000,
			want: olocaltxmonitor.MempoolCapacity{
				ExUnitsMemory:         2 * (previewBlockExMemory + 3),
				ExUnitsSteps:          2 * (previewBlockExSteps + 5),
				ReferenceScriptsBytes: 2 * (1<<20 + 7),
			},
		},
		{
			name: "babbage has no reference-script measure",
			pparams: &babbage.BabbageProtocolParameters{
				MaxBlockBodySize: previewMaxBlockBodySize,
				MaxBlockExUnits: lcommon.ExUnits{
					Memory: previewBlockExMemory,
					Steps:  previewBlockExSteps,
				},
			},
			capacity: 2 * previewBlockTxBytes,
			want: olocaltxmonitor.MempoolCapacity{
				ExUnitsMemory: 144_000_000,
				ExUnitsSteps:  40_000_000_000,
			},
		},
		{
			name: "alonzo has no reference-script measure",
			pparams: &alonzo.AlonzoProtocolParameters{
				MaxBlockBodySize: previewMaxBlockBodySize,
				MaxBlockExUnits:  lcommon.ExUnits{Memory: 10, Steps: 20},
			},
			capacity: 3 * previewBlockTxBytes,
			want: olocaltxmonitor.MempoolCapacity{
				ExUnitsMemory: 30,
				ExUnitsSteps:  60,
			},
		},
		{
			name: "mary has only the byte measure",
			pparams: &mary.MaryProtocolParameters{
				MaxBlockBodySize: previewMaxBlockBodySize,
			},
			capacity: 2 * previewBlockTxBytes,
		},
		{
			name:     "shelley has only the byte measure",
			pparams:  &shelley.ShelleyProtocolParameters{},
			capacity: 2 * previewBlockTxBytes,
		},
		{
			name:     "no parameters",
			capacity: 2 * previewBlockTxBytes,
		},
		{
			name:     "nil alonzo parameters pointer",
			pparams:  (*alonzo.AlonzoProtocolParameters)(nil),
			capacity: 2 * previewBlockTxBytes,
		},
		{
			name:     "nil babbage parameters pointer",
			pparams:  (*babbage.BabbageProtocolParameters)(nil),
			capacity: 2 * previewBlockTxBytes,
		},
		{
			name:     "nil conway parameters pointer",
			pparams:  (*conway.ConwayProtocolParameters)(nil),
			capacity: 2 * previewBlockTxBytes,
		},
		{
			name:     "nil dijkstra parameters pointer",
			pparams:  (*dijkstra.DijkstraProtocolParameters)(nil),
			capacity: 2 * previewBlockTxBytes,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(
				t,
				tc.want,
				localtxmonitorMeasuresCapacity(tc.pparams, tc.capacity),
			)
		})
	}
}

// measuresTestLedger answers the current protocol parameters for the
// wrapped test ledger.
type measuresTestLedger struct {
	ProtocolLedger
	pparams lcommon.ProtocolParameters
}

func (l *measuresTestLedger) GetCurrentPParams() lcommon.ProtocolParameters {
	return l.pparams
}

func measuresTestTx(
	t *testing.T,
	inputs []shelley.ShelleyTransactionInput,
	referenceInputs []shelley.ShelleyTransactionInput,
	script []byte,
	exUnits []lcommon.ExUnits,
) ([]byte, gledger.Transaction) {
	t.Helper()
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{1}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	out := babbage.BabbageTransactionOutput{
		OutputAddress: addr,
		OutputAmount:  mary.MaryTransactionOutputValue{Amount: 2_000_000},
	}
	if script != nil {
		out.TxOutScriptRef = &lcommon.ScriptRef{
			Type:   lcommon.ScriptRefTypePlutusV3,
			Script: lcommon.PlutusV3Script(script),
		}
	}
	tx := &conway.ConwayTransaction{
		Body: conway.ConwayTransactionBody{
			TxInputs:  conway.NewConwayTransactionInputSet(inputs),
			TxOutputs: []babbage.BabbageTransactionOutput{out},
			TxFee:     1,
		},
		TxIsValid: true,
	}
	if len(referenceInputs) > 0 {
		tx.Body.TxReferenceInputs = cbor.NewSetType(referenceInputs, false)
	}
	if len(exUnits) > 0 {
		redeemers := make(map[lcommon.RedeemerKey]lcommon.RedeemerValue)
		for i, units := range exUnits {
			redeemers[lcommon.RedeemerKey{
				Tag:   lcommon.RedeemerTagSpend,
				Index: uint32(i), // #nosec G115 -- test fixture index
			}] = lcommon.RedeemerValue{
				Data:    lcommon.Datum{Data: data.NewConstr(0)},
				ExUnits: units,
			}
		}
		tx.WitnessSet.WsRedeemers = conway.ConwayRedeemers{
			Redeemers: redeemers,
		}
	}
	raw, err := cbor.Encode(tx)
	require.NoError(t, err)
	decoded, err := gledger.NewTransactionFromCbor(
		uint(conway.EraIdConway), raw,
	)
	require.NoError(t, err)
	return raw, decoded
}

func measuresTestInput(
	t *testing.T,
	txId []byte,
	index int,
) shelley.ShelleyTransactionInput {
	t.Helper()
	input, err := shelley.NewShelleyTransactionInput(
		fmt.Sprintf("%x", txId), index,
	)
	require.NoError(t, err)
	return input
}

// mempoolTestTxSize is the size the mempool monitor counts for a Conway
// transaction: its length without the one-byte IsValid flag, which the ledger
// size leaves out, plus the reference mempool's four-byte per-transaction
// overhead.
func mempoolTestTxSize(raw []byte) int {
	const isValidFlagSize, perTxOverhead = 1, 4
	return len(raw) - isValidFlagSize + perTxOverhead
}

// TestLocaltxmonitorProtocol_GetMeasures drives GetMeasures over a real
// connection: each measure's size is summed over the snapshot's
// transactions, and its capacity is derived from the current protocol
// parameters and the mempool's byte capacity, which GetSizes reports too.
func TestLocaltxmonitorProtocol_GetMeasures(t *testing.T) {
	t.Parallel()

	o, _ := newTxSubmissionTestOuroboros(t, func(cfg *mempool.MempoolConfig) {
		cfg.MempoolCapacity = 2 * previewBlockTxBytes
	})
	installTestLedger(o, newTestLedgerState(t))
	o.ledgerState = &measuresTestLedger{
		ProtocolLedger: o.ledgerState,
		pparams:        previewConwayPParams(),
	}

	script := bytes.Repeat([]byte{0x5c}, 1_500)
	parentRaw, parent := measuresTestTx(
		t,
		[]shelley.ShelleyTransactionInput{
			measuresTestInput(t, bytes.Repeat([]byte{9}, 32), 0),
		},
		nil,
		script,
		nil,
	)
	childRaw, _ := measuresTestTx(
		t,
		[]shelley.ShelleyTransactionInput{
			measuresTestInput(t, bytes.Repeat([]byte{8}, 32), 1),
		},
		[]shelley.ShelleyTransactionInput{
			measuresTestInput(t, parent.Hash().Bytes(), 0),
		},
		nil,
		[]lcommon.ExUnits{
			{Memory: 200_000, Steps: 70_000_000},
			{Memory: 252_015, Steps: 72_565_456},
		},
	)
	for _, raw := range [][]byte{parentRaw, childRaw} {
		require.NoError(t, o.mempool.AddTransaction(
			context.Background(), uint(conway.EraIdConway), raw,
		))
	}

	conn := newNtCTestClientConn(
		t,
		ouroboros.WithLocalTxMonitorConfig(
			olocaltxmonitor.NewConfig(o.localtxmonitorServerConnOpts()...),
		),
	)
	client := conn.LocalTxMonitor().Client
	require.NotNil(t, client)
	require.NoError(t, client.Acquire())

	measures, err := client.GetMeasures()
	require.NoError(t, err)
	require.Equal(t, uint32(2), measures.TxCount)
	require.Equal(t,
		map[string]olocaltxmonitor.MeasureSizeAndCapacity{
			olocaltxmonitor.MeasureTransactionBytes: {
				Size: uint64(
					mempoolTestTxSize(parentRaw) + mempoolTestTxSize(childRaw),
				),
				Capacity: 2 * previewBlockTxBytes,
			},
			olocaltxmonitor.MeasureExUnitsMemory: {
				Size:     452_015,
				Capacity: 144_000_000,
			},
			olocaltxmonitor.MeasureExUnitsSteps: {
				Size:     142_565_456,
				Capacity: 40_000_000_000,
			},
			olocaltxmonitor.MeasureReferenceScriptsBytes: {
				Size:     uint64(len(script)),
				Capacity: 2_097_152,
			},
		},
		measures.Measures,
	)

	capacity, _, _, err := client.GetSizes()
	require.NoError(t, err)
	require.Equal(t, uint32(2*previewBlockTxBytes), capacity)
	require.NoError(t, client.Release())
}
