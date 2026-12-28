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
	"reflect"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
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

	info, err := adapter.EpochProtocolParams(t.Context(), 210)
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

// TestEpochProtocolParamsReportsEnactedPlutusV2CostModel follows Preview's
// history: the Babbage transition at epoch 3 fabricates a PlutusV2 cost model,
// a proposal carrying one in epoch 3 misses the update quorum, and one in
// epoch 8 reaches it. Only epochs from 9 report PlutusV2, although the
// enacted model is value-identical to the fabricated one.
func TestEpochProtocolParamsReportsEnactedPlutusV2CostModel(t *testing.T) {
	t.Parallel()

	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	quorum := nodeConfig.ShelleyGenesis().UpdateQuorum
	adapter, store, _ := newDBBackedAdapter(t, nodeConfig)

	for epoch := uint64(2); epoch <= 10; epoch++ {
		era := babbage.EraIdBabbage
		if epoch == 2 {
			era = alonzo.EraIdAlonzo
		}
		_, err := store.Exec(`
INSERT INTO epoch (epoch_id, start_slot, length_in_slots, slot_length, era_id, nonce)
VALUES (?, ?, ?, ?, ?, ?)`,
			epoch, epoch*86400, 86400, 1000, era,
			bytes.Repeat([]byte{byte(epoch)}, 32),
		)
		require.NoError(t, err)
	}
	v1 := []int64{205665, 812, 1, 1}
	sizes := func(pp *babbage.BabbageProtocolParameters) {
		pp.MaxBlockBodySize = 65536
		pp.MaxTxSize = 16384
		pp.MaxBlockHeaderSize = 1100
		pp.ProtocolMajor = 7
	}
	insertPParams := func(epoch uint64, era uint, pp any) {
		t.Helper()
		pparamsCbor, err := cbor.Encode(pp)
		require.NoError(t, err)
		_, err = store.Exec(`
INSERT INTO pparams (cbor, added_slot, epoch, era_id)
VALUES (?, ?, ?, ?)`,
			pparamsCbor, epoch*86400, epoch, era,
		)
		require.NoError(t, err)
	}
	alonzoPParams := &alonzo.AlonzoProtocolParameters{
		MaxBlockBodySize:   65536,
		MaxTxSize:          16384,
		MaxBlockHeaderSize: 1100,
		ProtocolMajor:      7,
		CostModels:         map[uint][]int64{0: v1},
	}
	insertPParams(3, alonzo.EraIdAlonzo, alonzoPParams)
	transitioned := &babbage.BabbageProtocolParameters{
		CostModels: map[uint][]int64{
			0: v1,
			1: eras.DefaultPlutusV2CostModel,
		},
	}
	sizes(transitioned)
	insertPParams(3, babbage.EraIdBabbage, transitioned)
	// A row at epoch 4 that no enactment wrote, as a snapshot import or
	// backfill leaves, makes reporting judge the epoch-3 proposal by quorum.
	insertPParams(4, babbage.EraIdBabbage, transitioned)
	insertPParams(9, babbage.EraIdBabbage, transitioned)

	// Key 18 is a protocol parameter update's cost models.
	proposal, err := cbor.Encode(map[uint]any{
		18: map[uint][]int64{1: eras.DefaultPlutusV2CostModel},
	})
	require.NoError(t, err)
	propose := func(epoch uint64, proposers int) {
		t.Helper()
		for i := range proposers {
			_, err := store.Exec(`
INSERT INTO pparam_update (genesis_hash, cbor, added_slot, epoch)
VALUES (?, ?, ?, ?)`,
				bytes.Repeat([]byte{byte(i + 1)}, 28),
				payloadColumn(t, store, proposal),
				epoch*86400+100,
				epoch,
			)
			require.NoError(t, err)
		}
	}
	propose(3, quorum-1)
	propose(8, quorum)

	for epoch, want := range map[uint64]map[string][]int64{
		3:  {"PlutusV1": v1},
		4:  {"PlutusV1": v1},
		5:  {"PlutusV1": v1},
		8:  {"PlutusV1": v1},
		9:  {"PlutusV1": v1, "PlutusV2": eras.DefaultPlutusV2CostModel},
		10: {"PlutusV1": v1, "PlutusV2": eras.DefaultPlutusV2CostModel},
	} {
		info, err := adapter.EpochProtocolParams(t.Context(), epoch)
		require.NoError(t, err)
		require.NotNil(t, info.CostModelsRaw)
		assert.Equal(t, want, *info.CostModelsRaw, "epoch %d", epoch)
	}
}

// TestCurrentProtocolParamsAreConvertedOncePerConsensusContext requires
// repeated reads of an unchanged context to share the converted cost models
// and the encoded response body, and a changed context to rebuild them.
func TestCurrentProtocolParamsAreConvertedOncePerConsensusContext(
	t *testing.T,
) {
	t.Parallel()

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
	require.NoError(t, fx.utxoSet.ApplyLedgerChanges(nil, ledger.LedgerChanges{
		Epochs: []models.Epoch{{
			EraId:         babbage.EraIdBabbage,
			LengthInSlots: uint(nodeConfig.ShelleyGenesis().EpochLength),
			SlotLength:    1_000,
			Nonce:         bytes.Repeat([]byte{0x1a}, 32),
		}},
	}))
	startAdapterLedgerWithPParams(t, fx.adapter, babbage.EraIdBabbage,
		&babbage.BabbageProtocolParameters{
			AdaPerUtxoByte: 4310,
			CostModels:     map[uint][]int64{0: {1, 2, 3}},
		},
	)

	first, err := fx.adapter.CurrentProtocolParams()
	require.NoError(t, err)
	second, err := fx.adapter.CurrentProtocolParams()
	require.NoError(t, err)
	require.NotEmpty(t, first.CostModels)
	assert.Equal(
		t,
		reflect.ValueOf(first.CostModels).Pointer(),
		reflect.ValueOf(second.CostModels).Pointer(),
		"an unchanged context must not rebuild the cost-model view",
	)

	body, err := fx.adapter.LatestProtocolParamsJSON()
	require.NoError(t, err)
	var want bytes.Buffer
	require.NoError(t, json.NewEncoder(&want).Encode(
		protocolParamsResponse(first),
	))
	assert.Equal(t, want.Bytes(), body)
	again, err := fx.adapter.LatestProtocolParamsJSON()
	require.NoError(t, err)
	assert.Same(t, &body[0], &again[0], "the body must be encoded once")

	// Concurrent first requests for a new context share one conversion.
	fx.adapter.paramsCache.Store(nil)
	const readers = 16
	pointers := make([]uintptr, readers)
	bodies := make([][]byte, readers)
	var wg sync.WaitGroup
	for i := range readers {
		wg.Go(func() {
			info, err := fx.adapter.CurrentProtocolParams()
			assert.NoError(t, err)
			pointers[i] = reflect.ValueOf(info.CostModels).Pointer()
			bodies[i], err = fx.adapter.LatestProtocolParamsJSON()
			assert.NoError(t, err)
		})
	}
	wg.Wait()
	for i := 1; i < readers; i++ {
		assert.Equal(t, pointers[0], pointers[i])
		assert.Same(t, &bodies[0][0], &bodies[i][0])
	}

	// An entry from another consensus context must not be served.
	stale := &currentParamsEntry{
		generation: fx.adapter.ledgerState.ConsensusContextGeneration() + 1,
		info:       ProtocolParamsInfo{Epoch: 9999},
	}
	fx.adapter.paramsCache.Store(stale)
	rebuilt, err := fx.adapter.CurrentProtocolParams()
	require.NoError(t, err)
	assert.Equal(t, first.Epoch, rebuilt.Epoch)
	assert.Equal(t, "4310", rebuilt.MinUtxo)
}
