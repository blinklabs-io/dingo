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

package blockfrost

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// alonzoNullableKeys are the epoch_param_content fields the OpenAPI spec
// makes nullable because they do not exist before Alonzo.
var alonzoNullableKeys = []string{
	"price_mem",
	"price_step",
	"max_tx_ex_mem",
	"max_tx_ex_steps",
	"max_block_ex_mem",
	"max_block_ex_steps",
	"max_val_size",
	"collateral_percent",
	"max_collateral_inputs",
	"coins_per_utxo_size",
	"coins_per_utxo_word",
}

func decodeParamsJSON(t *testing.T, resp ProtocolParamsResponse) map[string]any {
	t.Helper()
	data, err := json.Marshal(resp)
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(data, &decoded))
	return decoded
}

// TestEpochProtocolParamsShelleyReportsEpochValues reads a Shelley epoch
// through the stored epoch and parameter rows, the path behind
// GET /epochs/{number}/parameters, and requires the epoch's own nonce, d,
// minUTxOValue and minPoolCost rather than constants.
func TestEpochProtocolParamsShelleyReportsEpochValues(t *testing.T) {
	t.Parallel()

	adapter, store, _ := newDBBackedAdapter(t)
	nonce := bytes.Repeat([]byte{0xdd, 0xf3}, 16)
	_, err := store.Exec(`
INSERT INTO epoch (epoch_id, start_slot, length_in_slots, slot_length, era_id, nonce)
VALUES (?, ?, ?, ?, ?, ?)`,
		210, 210*432000, 432000, 1000, shelley.EraIdShelley, nonce,
	)
	require.NoError(t, err)
	pparamsCbor, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		MinFeeA:            44,
		MinFeeB:            155381,
		MaxBlockBodySize:   65536,
		MaxTxSize:          16384,
		MaxBlockHeaderSize: 1100,
		KeyDeposit:         2000000,
		PoolDeposit:        500000000,
		MaxEpoch:           18,
		NOpt:               150,
		A0:                 rat(3, 10),
		Rho:                rat(3, 1000),
		Tau:                rat(2, 10),
		Decentralization:   rat(1, 1),
		ExtraEntropy:       common.Nonce{Type: common.NonceTypeNeutral},
		ProtocolMajor:      2,
		ProtocolMinor:      0,
		MinUtxoValue:       1000000,
		MinPoolCost:        340000000,
	})
	require.NoError(t, err)
	_, err = store.Exec(`
INSERT INTO pparams (cbor, added_slot, epoch, era_id)
VALUES (?, ?, ?, ?)`,
		pparamsCbor, 210*432000, 210, shelley.EraIdShelley,
	)
	require.NoError(t, err)

	info, err := adapter.EpochProtocolParams(210)
	require.NoError(t, err)
	resp := protocolParamsResponse(info)

	assert.Equal(t, hex.EncodeToString(nonce), resp.Nonce)
	assert.Equal(t, "1000000", resp.MinUtxo)
	assert.InDelta(t, 1.0, resp.DecentralisationParam, 1e-9)
	assert.Equal(t, "340000000", resp.MinPoolCost)
	assert.Nil(t, resp.ExtraEntropy, "neutral extra entropy is null")

	decoded := decodeParamsJSON(t, resp)
	for _, key := range alonzoNullableKeys {
		value, present := decoded[key]
		assert.Truef(t, present, "key %q must be present", key)
		assert.Nilf(t, value, "key %q must be null before Alonzo", key)
	}
	assert.Nil(t, decoded["extra_entropy"])
}

func TestProtocolParamsInfoFromNativeEraValues(t *testing.T) {
	t.Parallel()

	entropy := common.Nonce{Type: common.NonceTypeNonce}
	copy(entropy.Value[:], bytes.Repeat([]byte{0xab}, 32))

	tests := []struct {
		name         string
		pp           common.ProtocolParameters
		minUtxo      string
		minPoolCost  string
		d            float64
		extraEntropy *string
		coinsPerUtxo *string
	}{
		{
			name: "Mary reads minUTxOValue and d",
			pp: &mary.MaryProtocolParameters{
				Decentralization: rat(8, 25),
				ExtraEntropy:     entropy,
				MinUtxoValue:     1000000,
				MinPoolCost:      340000000,
			},
			minUtxo:      "1000000",
			minPoolCost:  "340000000",
			d:            0.32,
			extraEntropy: new(hex.EncodeToString(entropy.Value[:])),
		},
		{
			name: "Alonzo min_utxo is coins per UTxO word",
			pp: &alonzo.AlonzoProtocolParameters{
				Decentralization: rat(1, 2),
				MinUtxoValue:     1000000,
				MinPoolCost:      340000000,
				AdaPerUtxoByte:   34482,
			},
			minUtxo:      "34482",
			minPoolCost:  "340000000",
			d:            0.5,
			coinsPerUtxo: new("34482"),
		},
		{
			name: "Babbage has no d",
			pp: &babbage.BabbageProtocolParameters{
				MinPoolCost:    170000000,
				AdaPerUtxoByte: 4310,
			},
			minUtxo:      "4310",
			minPoolCost:  "170000000",
			d:            0,
			coinsPerUtxo: new("4310"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			info, err := protocolParamsInfoFromNative(tt.pp, 1)
			require.NoError(t, err)
			resp := protocolParamsResponse(info)
			assert.Equal(t, tt.minUtxo, resp.MinUtxo)
			assert.Equal(t, tt.minPoolCost, resp.MinPoolCost)
			assert.InDelta(t, tt.d, resp.DecentralisationParam, 1e-9)
			assert.Equal(t, tt.extraEntropy, resp.ExtraEntropy)
			assert.Equal(t, tt.coinsPerUtxo, resp.CoinsPerUtxoSize)
			assert.Equal(t, tt.coinsPerUtxo, resp.CoinsPerUtxoWord)
		})
	}
}

// TestCurrentProtocolParamsReportsEpochNonce covers
// GET /epochs/latest/parameters, which reads the current parameters from the
// ledger rather than from a stored parameter row.
func TestCurrentProtocolParamsReportsEpochNonce(t *testing.T) {
	t.Parallel()

	// The ledger has entered the epoch but the IndexerDB has no row for it
	// yet, as right after a rollover: the nonce must come from the ledger.
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS, cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	fx := newAdapterFixtureWithLedgerConfig(t, dbtest.IndexerOptions{},
		ledger.LedgerStateConfig{
			CardanoNodeConfig:     nodeConfig,
			ManualBlockProcessing: true,
		},
	)
	nonce := bytes.Repeat([]byte{0x1a, 0x3b}, 16)
	require.NoError(t, fx.utxoSet.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		Epochs: []models.Epoch{{
			EraId:         babbage.EraIdBabbage,
			LengthInSlots: uint(nodeConfig.ShelleyGenesis().EpochLength),
			SlotLength:    1_000,
			Nonce:         nonce,
		}},
	}))
	startAdapterLedgerWithPParams(t, fx.adapter, babbage.EraIdBabbage,
		&babbage.BabbageProtocolParameters{AdaPerUtxoByte: 4310},
	)

	info, err := fx.adapter.CurrentProtocolParams()
	require.NoError(t, err)

	assert.Equal(t, hex.EncodeToString(nonce), info.Nonce)
	assert.Equal(t, "4310", info.MinUtxo)
}
