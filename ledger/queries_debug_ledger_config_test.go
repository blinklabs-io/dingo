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
	"os"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// TestQueryDebugLedgerConfigAnswersTopLevelQuery sends the top-level query
// [4] through the query dispatch and expects cardano-node's Preview reply. The
// node that recorded the reply ran the Preview configuration kept in
// testdata-lsq/preview_config_11_2_1.json, which names no Dijkstra genesis.
func TestQueryDebugLedgerConfigAnswersTopLevelQuery(t *testing.T) {
	t.Parallel()
	want, err := os.ReadFile(
		"../config/cardano/testdata-lsq/debug_ledger_config_preview.cbor",
	)
	require.NoError(t, err)
	dir := t.TempDir()
	for _, name := range []string{
		"byron-genesis.json",
		"shelley-genesis.json",
		"alonzo-genesis.json",
		"conway-genesis.json",
		"checkpoints.json",
	} {
		data, err := os.ReadFile("../config/cardano/preview/" + name)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(dir+"/"+name, data, 0o644))
	}
	data, err := os.ReadFile(
		"../config/cardano/testdata-lsq/preview_config_11_2_1.json",
	)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dir+"/config.json", data, 0o644))
	cfg, err := cardano.NewCardanoNodeConfigFromFile(dir + "/config.json")
	require.NoError(t, err)
	ls := &LedgerState{
		db:         newTestDB(t),
		currentEra: eras.ConwayEraDesc,
		config:     LedgerStateConfig{CardanoNodeConfig: cfg},
	}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()

	var wrapper olocalstatequery.QueryWrapper
	_, err = cbor.Decode([]byte{0x81, 0x04}, &wrapper)
	require.NoError(t, err)

	result, err := ls.Query(t.Context(), wrapper.Query, QueryPoint{})
	require.NoError(t, err)
	got, err := cbor.Encode(result)
	require.NoError(t, err)
	require.Equal(t, want, got)
}
