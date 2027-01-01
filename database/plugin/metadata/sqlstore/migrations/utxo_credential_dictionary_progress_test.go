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

package migrations_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

func TestUtxoCredentialDictionaryReportsEachIndexBuild(t *testing.T) {
	t.Parallel()
	db, path := credentialDictionaryDB(
		t, credentialDictionaryUtxos, credentialDictionaryAddressTxs,
	)
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	var logs bytes.Buffer
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry[:utxoCredentialDictionaryVersion],
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
		Logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
	}
	require.NoError(t, runner.Run(context.Background()))

	type record struct {
		Msg      string `json:"msg"`
		Index    string `json:"index"`
		Table    string `json:"table"`
		Position int    `json:"position"`
		Total    int    `json:"total"`
		Duration *int64 `json:"duration"`
	}
	var started, built []record
	decoder := json.NewDecoder(&logs)
	for decoder.More() {
		var r record
		require.NoError(t, decoder.Decode(&r))
		switch r.Msg {
		case "building index":
			started = append(started, r)
		case "built index":
			built = append(built, r)
		}
	}
	require.Len(t, started, 12)
	require.Len(t, built, 12)
	require.Equal(t, "idx_utxo_tx_id_output_idx", started[0].Index)
	require.Equal(t, "utxo", started[0].Table)
	require.Equal(t, "idx_addr_tx_stake_position", started[11].Index)
	require.Equal(t, "address_transaction", started[11].Table)
	for i := range started {
		require.Equal(t, i+1, started[i].Position)
		require.Equal(t, 12, started[i].Total)
		require.Equal(t, started[i].Index, built[i].Index)
		require.NotNil(t, built[i].Duration)
	}
}
