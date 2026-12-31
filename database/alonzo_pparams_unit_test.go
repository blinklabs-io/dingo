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

package database

import (
	"bytes"
	"slices"
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

func TestCheckNodeSettingsRejectsUnsafeAlonzoPParamsUnit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		marker  string
		delete  bool
		wantErr string
	}{
		{
			name:    "legacy byte encoding",
			marker:  nodesettings.AlonzoPParamsUnitLegacyByteV0,
			wantErr: "legacy byte units",
		},
		{
			name:    "unknown encoding",
			marker:  "future-unit-v99",
			wantErr: "unknown value",
		},
		{
			name:    "missing marker",
			delete:  true,
			wantErr: "marker is missing",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dataDir := t.TempDir()
			cfg := &Config{
				DataDir:     dataDir,
				StorageMode: "core",
				Network:     "preprod",
				Role:        RoleReleased,
			}
			db, err := newTestDatabase(t, cfg)
			require.NoError(t, err)
			if tt.marker == nodesettings.AlonzoPParamsUnitLegacyByteV0 {
				require.NoError(t, db.SetPParams(
					[]byte{0x80},
					0,
					0,
					alonzo.EraIdAlonzo,
					nil,
				))
			}
			require.NoError(t, closeTestDatabase(db))

			if tt.delete {
				deleteNodeSettingAt(t, dataDir,
					nodesettings.AlonzoPParamsUnitGateName,
				)
			} else {
				setNodeSettingAt(t, dataDir,
					nodesettings.AlonzoPParamsUnitGateName, tt.marker,
				)
			}

			_, err = newTestDatabase(t, cfg)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestReconcileAlonzoPParamsUnitAfterRecovery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		marker       string
		keepAlonzo   bool
		nullEpochRow bool
		wantMarker   string
	}{
		{
			name:       "legacy row removed by recovery",
			marker:     nodesettings.AlonzoPParamsUnitLegacyByteV0,
			wantMarker: nodesettings.AlonzoPParamsUnitWordV1,
		},
		{
			name:       "legacy row survives recovery",
			marker:     nodesettings.AlonzoPParamsUnitLegacyByteV0,
			keepAlonzo: true,
			wantMarker: nodesettings.AlonzoPParamsUnitLegacyByteV0,
		},
		{
			name:         "legacy row with null epoch survives recovery",
			marker:       nodesettings.AlonzoPParamsUnitLegacyByteV0,
			nullEpochRow: true,
			wantMarker:   nodesettings.AlonzoPParamsUnitLegacyByteV0,
		},
		{
			name:       "unknown marker is not inferred",
			marker:     "future-unit-v99",
			wantMarker: "future-unit-v99",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dataDir := t.TempDir()
			db, err := newTestDatabase(t, &Config{
				DataDir:     dataDir,
				StorageMode: "core",
				Network:     "preprod",
				Role:        RoleReleased,
			})
			require.NoError(t, err)
			if !tt.nullEpochRow {
				require.NoError(t, db.SetPParams(
					[]byte{0x80},
					10,
					0,
					alonzo.EraIdAlonzo,
					nil,
				))
			} else {
				sqlDB, err := openMetadataSQLite(dataDir)
				require.NoError(t, err)
				_, err = sqlDB.Exec(`
INSERT INTO pparams (cbor, added_slot, epoch, era_id)
VALUES (X'80', 10, NULL, ?)`, alonzo.EraIdAlonzo)
				require.NoError(t, err)
				require.NoError(t, sqlDB.Close())
			}
			require.NoError(t, db.SetNodeSettingsGates(context.Background(),
				nodesettings.Values{
					nodesettings.AlonzoPParamsUnitGateName: tt.marker,
				},
			))
			if !tt.keepAlonzo && !tt.nullEpochRow {
				require.NoError(
					t,
					db.DeletePParamsAfterSlot(context.Background(), 0, nil),
				)
			}

			require.NoError(t, db.ReconcileAlonzoPParamsUnitAfterRecovery(context.Background()))
			gates, err := db.NodeSettingsGates(context.Background())
			require.NoError(t, err)
			require.Equal(t, tt.wantMarker,
				gates[nodesettings.AlonzoPParamsUnitGateName])
		})
	}
}

func TestCheckNodeSettingsRepairsStrandedLegacyMarker(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	cfg := &Config{
		DataDir:     dataDir,
		StorageMode: "core",
		Network:     "preprod",
		Role:        RoleReleased,
	}
	db, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(
		[]byte{0x80},
		10,
		0,
		alonzo.EraIdAlonzo,
		nil,
	))
	require.NoError(t, db.SetNodeSettingsGates(context.Background(),
		nodesettings.Values{
			nodesettings.AlonzoPParamsUnitGateName: nodesettings.AlonzoPParamsUnitLegacyByteV0,
		},
	))
	// Model a crash after rollback's metadata truncate committed but before
	// the recovery path could rewrite the conservative marker.
	require.NoError(t, db.DeletePParamsAfterSlot(context.Background(), 0, nil))
	require.NoError(t, closeTestDatabase(db))

	reopened, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closeTestDatabase(reopened)) })
	gates, err := reopened.NodeSettingsGates(context.Background())
	require.NoError(t, err)
	require.Equal(t, nodesettings.AlonzoPParamsUnitWordV1,
		gates[nodesettings.AlonzoPParamsUnitGateName])
}

// alonzoPParamsUnitMarkerAt reads the unit marker out of a closed
// database's node settings.
func alonzoPParamsUnitMarkerAt(t *testing.T, dataDir string) string {
	t.Helper()
	return nodeSettingsAt(t, dataDir)[nodesettings.AlonzoPParamsUnitGateName]
}

// alonzoPParamsCbor encodes an Alonzo protocol-parameter row holding the
// supplied key 17 value, the way the ledger persists one.
func alonzoPParamsCbor(t *testing.T, adaPerUtxoByte uint64) []byte {
	t.Helper()
	params := alonzo.AlonzoProtocolParameters{
		AdaPerUtxoByte: adaPerUtxoByte,
	}
	encoded, err := cbor.Encode(&params)
	require.NoError(t, err)
	return encoded
}

// alonzoRowKey17 reads key 17 back out of the single persisted Alonzo row.
func alonzoRowKey17(t *testing.T, dataDir string) uint64 {
	t.Helper()
	sqlDB, err := openMetadataSQLite(dataDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, sqlDB.Close()) }()
	var stored []byte
	require.NoError(t, sqlDB.QueryRow(
		`SELECT cbor FROM pparams WHERE era_id = ?`,
		alonzo.EraIdAlonzo,
	).Scan(&stored))
	var params alonzo.AlonzoProtocolParameters
	_, err = cbor.Decode(stored, &params)
	require.NoError(t, err)
	return params.AdaPerUtxoByte
}

func TestRepairAlonzoPParamsUnitFromGenesis(t *testing.T) {
	t.Parallel()

	const genesisWord = 34482

	tests := []struct {
		name       string
		stored     uint64
		word       uint64
		wantMarker string
		wantKey17  uint64
		wantErr    string
	}{
		{
			name:       "lossy per-byte row is rewritten from genesis",
			stored:     genesisWord / 8,
			word:       genesisWord,
			wantMarker: nodesettings.AlonzoPParamsUnitWordV1,
			wantKey17:  genesisWord,
		},
		{
			// A crash between the row rewrite and the marker write leaves
			// this shape behind, and the next start has to finish rather
			// than demand a resync.
			name:       "already corrected row clears the marker",
			stored:     genesisWord,
			word:       genesisWord,
			wantMarker: nodesettings.AlonzoPParamsUnitWordV1,
			wantKey17:  genesisWord,
		},
		{
			name:      "chain-sourced row fails closed",
			stored:    genesisWord/8 + 1,
			word:      genesisWord,
			wantKey17: genesisWord/8 + 1,
			wantErr:   "came from an on-chain update",
		},
		{
			name:      "no genesis word supplied fails closed",
			stored:    genesisWord / 8,
			wantKey17: genesisWord / 8,
			wantErr:   "lovelacePerUTxOWord was not supplied",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dataDir := t.TempDir()
			cfg := &Config{
				DataDir:                   dataDir,
				StorageMode:               "core",
				Network:                   "preprod",
				Role:                      RoleReleased,
				AlonzoLovelacePerUtxoWord: tt.word,
			}
			db, err := newTestDatabase(t, cfg)
			require.NoError(t, err)
			require.NoError(t, db.SetPParams(
				alonzoPParamsCbor(t, tt.stored),
				0,
				0,
				alonzo.EraIdAlonzo,
				nil,
			))
			require.NoError(t, closeTestDatabase(db))

			setNodeSettingAt(t, dataDir,
				nodesettings.AlonzoPParamsUnitGateName,
				nodesettings.AlonzoPParamsUnitLegacyByteV0,
			)

			reopened, err := newTestDatabase(t, cfg)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.ErrorContains(t, err, "resync from genesis")
				require.Equal(
					t,
					nodesettings.AlonzoPParamsUnitLegacyByteV0,
					alonzoPParamsUnitMarkerAt(t, dataDir),
				)
				require.Equal(t, tt.wantKey17, alonzoRowKey17(t, dataDir))
				return
			}
			require.NoError(t, err)
			require.Equal(
				t,
				tt.wantMarker,
				alonzoPParamsUnitMarkerAt(t, dataDir),
			)
			require.NoError(t, closeTestDatabase(reopened))
			require.Equal(t, tt.wantKey17, alonzoRowKey17(t, dataDir))
		})
	}
}

// TestRepairAlonzoPParamsUnitIsIdempotent reopens a repaired database to
// confirm the second start neither re-reports legacy units nor rewrites the
// row again.
func TestRepairAlonzoPParamsUnitIsIdempotent(t *testing.T) {
	t.Parallel()

	const genesisWord = 34482
	dataDir := t.TempDir()
	cfg := &Config{
		DataDir:                   dataDir,
		StorageMode:               "core",
		Network:                   "preprod",
		Role:                      RoleReleased,
		AlonzoLovelacePerUtxoWord: genesisWord,
	}
	db, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(
		alonzoPParamsCbor(t, genesisWord/8),
		0,
		0,
		alonzo.EraIdAlonzo,
		nil,
	))
	require.NoError(t, closeTestDatabase(db))

	setNodeSettingAt(t, dataDir,
		nodesettings.AlonzoPParamsUnitGateName,
		nodesettings.AlonzoPParamsUnitLegacyByteV0,
	)

	for range 2 {
		reopened, err := newTestDatabase(t, cfg)
		require.NoError(t, err)
		require.NoError(t, closeTestDatabase(reopened))
		require.Equal(
			t,
			nodesettings.AlonzoPParamsUnitWordV1,
			alonzoPParamsUnitMarkerAt(t, dataDir),
		)
		require.Equal(t, uint64(genesisWord), alonzoRowKey17(t, dataDir))
	}
}

// alonzoRowCbor reads the single persisted Alonzo row's stored bytes back
// verbatim, so a test can assert the repair left them untouched rather than
// only that the decoded key 17 still reads the same.
func alonzoRowCbor(t *testing.T, dataDir string) []byte {
	t.Helper()
	sqlDB, err := openMetadataSQLite(dataDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, sqlDB.Close()) }()
	var stored []byte
	require.NoError(t, sqlDB.QueryRow(
		`SELECT cbor FROM pparams WHERE era_id = ?`,
		alonzo.EraIdAlonzo,
	).Scan(&stored))
	return stored
}

// TestRepairAlonzoPParamsUnitKeepsDefiniteCostModel stores an Alonzo row the
// way releases before the ledger cost-model length rule wrote it: PlutusV1's
// 166-item list with a definite-length head, which the current codec encodes
// indefinite. The repair must still apply, and must change nothing in the
// row but key 17, so the definite list survives byte for byte.
func TestRepairAlonzoPParamsUnitKeepsDefiniteCostModel(t *testing.T) {
	t.Parallel()

	const genesisWord = 34482
	params := mockledger.NewMockAlonzoProtocolParams()
	params.AdaPerUtxoByte = genesisWord / 8
	require.Len(t, params.CostModels[0], 166)
	canonical, err := cbor.Encode(&params)
	require.NoError(t, err)
	var items []cbor.RawMessage
	_, err = cbor.Decode(canonical, &items)
	require.NoError(t, err)
	// The cost models follow AdaPerUtxoByte in either stored layout.
	adaIndex, ok := alonzoAdaPerUtxoByteIndexByLen[len(items)]
	require.True(t, ok, "row has %d items", len(items))
	costModels := adaIndex + 1
	definiteCostModels, err := cbor.Encode(params.CostModels)
	require.NoError(t, err)
	definiteHead := []byte{0x98, 0xa6}
	require.True(
		t,
		bytes.Contains(definiteCostModels, definiteHead),
		"the generic encoder must write the 166-item list definite",
	)
	require.True(
		t,
		bytes.Contains(items[costModels], []byte{0x00, 0x9f}),
		"the current codec must write PlutusV1's list indefinite for the row to test anything",
	)
	require.False(
		t,
		bytes.Contains(items[costModels], definiteHead),
		"the current codec must not write PlutusV1's list definite",
	)
	items[costModels] = definiteCostModels
	stored, err := cbor.Encode(items)
	require.NoError(t, err)

	legacyHead := []byte{0x19, 0x10, 0xd6}
	wordHead := []byte{0x19, 0x86, 0xb2}
	require.Equal(
		t,
		1,
		bytes.Count(stored, legacyHead),
		"key 17's lossy encoding must appear exactly once to locate it",
	)
	want := bytes.Replace(stored, legacyHead, wordHead, 1)

	dataDir := t.TempDir()
	cfg := &Config{
		DataDir:                   dataDir,
		StorageMode:               "core",
		Network:                   "preprod",
		Role:                      RoleReleased,
		AlonzoLovelacePerUtxoWord: genesisWord,
	}
	db, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(stored, 0, 0, alonzo.EraIdAlonzo, nil))
	require.NoError(t, closeTestDatabase(db))
	require.Equal(t, stored, alonzoRowCbor(t, dataDir))

	setNodeSettingAt(t, dataDir,
		nodesettings.AlonzoPParamsUnitGateName,
		nodesettings.AlonzoPParamsUnitLegacyByteV0,
	)

	reopened, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(reopened))
	require.Equal(
		t,
		nodesettings.AlonzoPParamsUnitWordV1,
		alonzoPParamsUnitMarkerAt(t, dataDir),
	)
	require.Equal(t, want, alonzoRowCbor(t, dataDir))
}

// TestRepairAlonzoPParamsUnitKeepsNonMinimalItems stores a row whose integer
// heads are not the minimal ones the codec writes: MaxBlockHeaderSize and key
// 17 itself are widened to uint32 heads. Both still decode unchanged. The
// repair must keep the widened MaxBlockHeaderSize bytes this node cannot
// prove it wrote, and replace only key 17's item with the corrected value.
func TestRepairAlonzoPParamsUnitKeepsNonMinimalItems(t *testing.T) {
	t.Parallel()

	const genesisWord = 34482
	params := mockledger.NewMockAlonzoProtocolParams()
	params.AdaPerUtxoByte = genesisWord / 8
	canonical, err := cbor.Encode(&params)
	require.NoError(t, err)
	headerSizeHead := []byte{0x19, 0x04, 0x4c}
	wideHeaderSizeHead := []byte{0x1a, 0x00, 0x00, 0x04, 0x4c}
	legacyHead := []byte{0x19, 0x10, 0xd6}
	wideLegacyHead := []byte{0x1a, 0x00, 0x00, 0x10, 0xd6}
	for _, head := range [][]byte{headerSizeHead, legacyHead} {
		require.Equal(
			t,
			1,
			bytes.Count(canonical, head),
			"each minimal head must appear exactly once to widen it",
		)
	}
	stored := bytes.Replace(canonical, headerSizeHead, wideHeaderSizeHead, 1)
	stored = bytes.Replace(stored, legacyHead, wideLegacyHead, 1)
	var decoded alonzo.AlonzoProtocolParameters
	_, err = cbor.Decode(stored, &decoded)
	require.NoError(t, err, "the widened row must still decode as Alonzo")
	require.Equal(t, params, decoded)
	want := bytes.Replace(
		stored,
		wideLegacyHead,
		[]byte{0x19, 0x86, 0xb2},
		1,
	)

	dataDir := t.TempDir()
	cfg := &Config{
		DataDir:                   dataDir,
		StorageMode:               "core",
		Network:                   "preprod",
		Role:                      RoleReleased,
		AlonzoLovelacePerUtxoWord: genesisWord,
	}
	db, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(stored, 0, 0, alonzo.EraIdAlonzo, nil))
	require.NoError(t, closeTestDatabase(db))
	require.Equal(
		t,
		stored,
		alonzoRowCbor(t, dataDir),
		"the store must keep the row's bytes verbatim for this to test anything",
	)

	setNodeSettingAt(t, dataDir,
		nodesettings.AlonzoPParamsUnitGateName,
		nodesettings.AlonzoPParamsUnitLegacyByteV0,
	)

	reopened, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(t, closeTestDatabase(reopened))
	require.Equal(
		t,
		nodesettings.AlonzoPParamsUnitWordV1,
		alonzoPParamsUnitMarkerAt(t, dataDir),
	)
	require.Equal(t, want, alonzoRowCbor(t, dataDir))
}

// TestRepairAlonzoPParamsUnitRefusesUndecodableRow pins the first refusal: a
// row that does not decode as Alonzo parameters is never rewritten.
func TestRepairAlonzoPParamsUnitRefusesUndecodableRow(t *testing.T) {
	t.Parallel()

	const genesisWord = 34482
	stored := []byte{0xa0}
	dataDir := t.TempDir()
	cfg := &Config{
		DataDir:                   dataDir,
		StorageMode:               "core",
		Network:                   "preprod",
		Role:                      RoleReleased,
		AlonzoLovelacePerUtxoWord: genesisWord,
	}
	db, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(stored, 0, 0, alonzo.EraIdAlonzo, nil))
	require.NoError(t, closeTestDatabase(db))

	setNodeSettingAt(t, dataDir,
		nodesettings.AlonzoPParamsUnitGateName,
		nodesettings.AlonzoPParamsUnitLegacyByteV0,
	)

	_, err = newTestDatabase(t, cfg)
	require.ErrorContains(t, err, "does not decode as Alonzo")
	require.ErrorContains(t, err, "resync from genesis")
	require.Equal(
		t,
		nodesettings.AlonzoPParamsUnitLegacyByteV0,
		alonzoPParamsUnitMarkerAt(t, dataDir),
	)
	require.Equal(t, stored, alonzoRowCbor(t, dataDir))
}

// TestRepairAlonzoPParamsUnitRefusesWordBelowEight pins the separability
// guard. A genesis word below 8 divides to a lossy form of 0, which a row
// legitimately holding key 17 = 0 cannot be told apart from, so the repair
// must refuse rather than rewrite it.
func TestRepairAlonzoPParamsUnitRefusesWordBelowEight(t *testing.T) {
	t.Parallel()

	const genesisWord = 4 // genesisWord / 8 == 0
	dataDir := t.TempDir()
	cfg := &Config{
		DataDir:                   dataDir,
		StorageMode:               "core",
		Network:                   "preprod",
		Role:                      RoleReleased,
		AlonzoLovelacePerUtxoWord: genesisWord,
	}
	db, err := newTestDatabase(t, cfg)
	require.NoError(t, err)
	require.NoError(
		t,
		db.SetPParams(alonzoPParamsCbor(t, 0), 0, 0, alonzo.EraIdAlonzo, nil),
	)
	require.NoError(t, closeTestDatabase(db))

	setNodeSettingAt(t, dataDir,
		nodesettings.AlonzoPParamsUnitGateName,
		nodesettings.AlonzoPParamsUnitLegacyByteV0,
	)

	_, err = newTestDatabase(t, cfg)
	require.ErrorContains(t, err, "is not separable from its per-byte form")
	require.ErrorContains(t, err, "resync from genesis")
	require.Equal(
		t,
		nodesettings.AlonzoPParamsUnitLegacyByteV0,
		alonzoPParamsUnitMarkerAt(t, dataDir),
		"a refused repair must leave the legacy marker in place",
	)
}

// openMetadataSQLite opens the store's metadata file for seeding or reading
// back a state the provider could not produce. Durability is irrelevant to a
// database the test discards, so synchronous=OFF skips the flush per write;
// journal_mode is left alone because the provider's WAL mode is file state.
func openMetadataSQLite(dataDir string) (*sql.DB, error) {
	return sql.Open(
		"sqlite",
		filepath.Join(dataDir, "metadata.sqlite")+
			"?_pragma=synchronous(OFF)",
	)
}

// Rows written before the reference layout carry 26 items: the protocol
// version as two items and a MinUtxoValue item. The repair rewrites key 17 in
// that layout as well as in the current 24-item one.
func TestReplaceAlonzoAdaPerUtxoByteInBothLayouts(t *testing.T) {
	t.Parallel()
	params := mockledger.NewMockAlonzoProtocolParams()
	params.AdaPerUtxoByte = 4310
	current, err := cbor.Encode(&params)
	require.NoError(t, err)
	var items []cbor.RawMessage
	_, err = cbor.Decode(current, &items)
	require.NoError(t, err)
	require.Len(t, items, 24)
	var version []cbor.RawMessage
	_, err = cbor.Decode(items[14], &version)
	require.NoError(t, err)
	require.Len(t, version, 2)
	minUtxo, err := cbor.Encode(uint64(0))
	require.NoError(t, err)
	legacyItems := slices.Concat(
		items[:14], version, []cbor.RawMessage{minUtxo}, items[15:],
	)
	require.Len(t, legacyItems, 26)
	legacy, err := cbor.Encode(legacyItems)
	require.NoError(t, err)

	for name, row := range map[string][]byte{"24 items": current, "26 items": legacy} {
		corrected, err := replaceAlonzoAdaPerUtxoByte(row, 34482)
		require.NoError(t, err, name)
		var got alonzo.AlonzoProtocolParameters
		_, err = cbor.Decode(corrected, &got)
		require.NoError(t, err, name)
		want := params
		want.AdaPerUtxoByte = 34482
		require.Equal(t, want, got, name)
	}
}
