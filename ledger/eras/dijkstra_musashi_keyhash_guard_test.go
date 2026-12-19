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
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// TestValidateTxDijkstraPlutusV4LegacyKeyHashGuards replays the phase-2
// validation of Musashi block 62236 transaction
// e92744dcfdaee4230fad8b6aecf4ddec3d1346ad114a878b8fa96069694f9a6e.
// Its body uses the backward-compatible bare-key-hash encoding for field 14.
// cardano-ledger exposes that hash as a key credential in txInfoGuards, which
// the minting script checks.
func TestValidateTxDijkstraPlutusV4LegacyKeyHashGuards(t *testing.T) {
	// Not t.Parallel: this test temporarily narrows the package-level phase-1
	// rule set so it can isolate phase-2 behavior from unavailable block state.
	txHex := strings.TrimSpace(string(readErasFixture(
		t,
		"musashi-dijkstra-62236-tx.hex",
	)))
	txWire, err := hex.DecodeString(txHex)
	require.NoError(t, err)

	// KleioScan returns the block-transaction envelope, whose final two fields
	// are auxiliary data then validity. The public constructor accepts the
	// mempool envelope, where those fields are validity then auxiliary data.
	var fields []cbor.RawMessage
	_, err = cbor.DecodeExact(txWire, &fields)
	require.NoError(t, err)
	require.Len(t, fields, 4)
	mempoolWire, err := cbor.Encode([]cbor.RawMessage{
		fields[0], fields[1], fields[3], fields[2],
	})
	require.NoError(t, err)
	tx, err := gdijkstra.NewDijkstraTransactionFromCbor(mempoolWire)
	require.NoError(t, err)
	require.Equal(
		t,
		"e92744dcfdaee4230fad8b6aecf4ddec3d1346ad114a878b8fa96069694f9a6e",
		tx.Hash().String(),
	)
	require.NotNil(t, tx.Body.TxGuards)
	require.Len(t, tx.Body.TxGuards.KeyHashes, 1)
	require.Empty(t, tx.Body.TxGuards.Credentials)

	spentOutputWire, err := hex.DecodeString(
		"a200581d60044fde7864c2d69741926aec490861f600a73777aee0749b00c562ce" +
			"01821a01734b8fa1581cab11a591876ff106379597e9faf3c2f07d2d92194378ee2" +
			"fa6403fffa1444d4e474f1a003c3f51",
	)
	require.NoError(t, err)
	var spentOutput gdijkstra.DijkstraTransactionOutput
	_, err = cbor.DecodeExact(spentOutputWire, &spentOutput)
	require.NoError(t, err)

	state := newMockLedgerState()
	state.networkId = uint(lcommon.AddressNetworkTestnet)
	state.slotToTime = func(slot uint64) (time.Time, error) {
		return time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC).
			Add(time.Duration(slot) * time.Second), nil
	}
	require.Len(t, tx.Inputs(), 1)
	state.addUtxo(tx.Inputs()[0], spentOutput)

	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		"musashi/config.json",
	)
	require.NoError(t, err)
	require.NotNil(t, cfg.DijkstraGenesis())
	v4CostModel := cfg.DijkstraGenesis().PlutusV4CostModel
	require.Len(t, v4CostModel, 369)
	params := &gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: gdijkstra.MinProtocolVersionDijkstra,
			},
			MaxTxExUnits: lcommon.ExUnits{
				Memory: 16_500_000,
				Steps:  10_000_000_000,
			},
			CostModels: map[uint][]int64{3: v4CostModel},
		},
	}

	// The field observation is a phase-2 behavior. Phase-1 validation is
	// independently covered and would require the rest of the block's state.
	originalRules := dijkstraPhase1UtxoValidationRules
	dijkstraPhase1UtxoValidationRules = nil
	t.Cleanup(func() { dijkstraPhase1UtxoValidationRules = originalRules })

	require.NoError(t, ValidateTxDijkstra(tx, 1_302_012, state, params))
}
