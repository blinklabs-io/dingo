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

package indexer

import (
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

// On mainnet the Shelley update that raised the protocol to major 3 was
// enacted at the same boundary as the hop to Allegra. The source-era update
// and the era translation both happen inside transition, so the major change
// must be measured from the parameters in force before the update, or the
// Allegra HARDFORK rule never runs.
func TestTransitionReportsMajorRaisedBySourceEraUpdate(t *testing.T) {
	t.Parallel()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("mainnet"), "mainnet", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), Network: "mainnet",
	})
	require.NoError(t, err)
	indexerDB, err := dbtest.NewIndexerDatabase(
		t, consensus, dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	d, err := NewDeriver(indexerDB, DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)

	const (
		submissionEpoch = uint64(3)
		newEpoch        = uint64(4)
		epochStart      = uint64(300)
		boundary        = epochStart + 100
	)
	archive := testutil.NewPayloadArchive()
	resolver, ok := indexerDB.Metadata().(types.PayloadResolverSetter)
	require.True(t, ok)
	resolver.SetPayloadResolver(archive)
	txn := indexerDB.Transaction(t.Context(), true)
	locator, ok := txn.Metadata().(types.PayloadLocatorSetter)
	require.True(t, ok)
	locator.SetPayloadLocator(archive)
	t.Cleanup(func() {
		_ = txn.Rollback()
		txn.Release()
	})
	for epoch, start := range map[uint64]uint64{
		submissionEpoch - 1: epochStart - 100,
		submissionEpoch:     epochStart,
	} {
		require.NoError(t, indexerDB.SetEpoch(
			start, epoch, nil, nil, nil, nil,
			eras.ShelleyEraDesc.Id, 1, 100, txn,
		))
	}
	update, err := cbor.Encode(map[uint64]any{14: []uint{3, 0}})
	require.NoError(t, err)
	for i := range d.updateQuorum() {
		require.NoError(t, indexerDB.SetPParamUpdate(
			[]byte{byte(i + 1)}, update, epochStart+uint64(i),
			submissionEpoch, txn,
		))
	}
	pparams := &shelley.ShelleyProtocolParameters{
		MinFeeA: 44, MinFeeB: 155381, MaxBlockBodySize: 65536,
		MaxTxSize: 16384, MaxBlockHeaderSize: 1100,
		ProtocolMajor: 2,
	}

	working, era, majors, err := d.transition(
		t.Context(), txn, eras.ShelleyEraDesc, pparams,
		eras.AllegraEraDesc.Id, newEpoch, boundary,
	)
	require.NoError(t, err)
	require.Equal(t, eras.AllegraEraDesc.Id, era.Id)
	require.Equal(t, uint(3), protocolMajor(working))
	require.Equal(t, []uint{3}, majors)
}
