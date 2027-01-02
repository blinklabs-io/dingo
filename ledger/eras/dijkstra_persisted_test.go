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

package eras_test

import (
	"errors"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

func previewDijkstraPParams(
	t *testing.T,
	models map[uint][]int64,
) (*cardano.CardanoNodeConfig, *dijkstra.DijkstraProtocolParameters) {
	t.Helper()
	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	conwayParams := mockledger.NewMockConwayProtocolParams()
	translated, err := eras.HardForkDijkstra(cfg, &conwayParams)
	require.NoError(t, err)
	pp := translated.(*dijkstra.DijkstraProtocolParameters)
	pp.CostModels = models
	return cfg, pp
}

func TestRehydratePersistedPParams(t *testing.T) {
	t.Parallel()

	cfg, pp := previewDijkstraPParams(t, map[uint][]int64{2: {71, 72}})
	genesisV4 := cfg.DijkstraGenesis().PlutusV4CostModel
	require.NotEmpty(t, genesisV4)

	got, err := eras.RehydratePersistedPParams(cfg, pp, nil)
	require.NoError(t, err)
	require.Equal(t, genesisV4, got.(*dijkstra.DijkstraProtocolParameters).CostModels[3])

	// An explicit model, even an empty one, is never replaced.
	_, pp = previewDijkstraPParams(t, map[uint][]int64{3: {}})
	got, err = eras.RehydratePersistedPParams(cfg, pp, nil)
	require.NoError(t, err)
	require.Empty(t, got.(*dijkstra.DijkstraProtocolParameters).CostModels[3])

	// Without a genesis nothing is supplied.
	_, pp = previewDijkstraPParams(t, map[uint][]int64{2: {71, 72}})
	got, err = eras.RehydratePersistedPParams(nil, pp, nil)
	require.NoError(t, err)
	require.NotContains(t, got.(*dijkstra.DijkstraProtocolParameters).CostModels, uint(3))

	// Other eras pass through untouched.
	conwayParams := mockledger.NewMockConwayProtocolParams()
	got, err = eras.RehydratePersistedPParams(cfg, &conwayParams, nil)
	require.NoError(t, err)
	require.Same(t, &conwayParams, got)
}

// genesislessDijkstraRow returns the stored row of a node that entered
// Dijkstra without a Dijkstra genesis, after change is applied to it.
func genesislessDijkstraRow(
	t *testing.T,
	change func(*dijkstra.DijkstraProtocolParameters),
) []byte {
	t.Helper()
	conwayParams := mockledger.NewMockConwayProtocolParams()
	translated, err := eras.HardForkDijkstra(nil, &conwayParams)
	require.NoError(t, err)
	pp := translated.(*dijkstra.DijkstraProtocolParameters)
	if change != nil {
		change(pp)
	}
	raw, err := cbor.Encode(pp)
	require.NoError(t, err)
	return raw
}

func rehydrateDijkstraRow(
	t *testing.T,
	cfg *cardano.CardanoNodeConfig,
	raw []byte,
) *dijkstra.DijkstraProtocolParameters {
	t.Helper()
	decoded, err := eras.DijkstraEraDesc.DecodePParamsFunc(raw)
	require.NoError(t, err)
	got, err := eras.RehydratePersistedPParams(cfg, decoded, nil)
	require.NoError(t, err)
	return got.(*dijkstra.DijkstraProtocolParameters)
}

// A row written without a Dijkstra genesis reads as the row the same hard fork
// writes with one.
func TestRehydratePersistedPParamsRestoresGenesislessRow(t *testing.T) {
	t.Parallel()

	cfg, withGenesis := previewDijkstraPParams(t, nil)
	withGenesis.CostModels = nil
	want, err := cbor.Encode(withGenesis)
	require.NoError(t, err)

	pp := rehydrateDijkstraRow(t, cfg, genesislessDijkstraRow(t, nil))
	require.Equal(t, cfg.DijkstraGenesis().PlutusV4CostModel, pp.CostModels[3])
	require.Equal(t, uint16(600), pp.LeiosCommitteeSize)
	require.Zero(t, pp.LeiosQuorumStakeThreshold.Cmp(big.NewRat(3, 4)))
	require.Equal(t, uint32(1000), pp.LeiosAnnouncementPeriodLength)
	require.Equal(t, uint32(4000), pp.LeiosVotePeriodLength)
	require.Equal(t, uint32(260000), pp.MaxEndorserBlockTxsSize)

	pp.CostModels = nil
	got, err := cbor.Encode(pp)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// Restoring the genesis must not undo what governance enacted.
func TestRehydratePersistedPParamsKeepsEnactedValues(t *testing.T) {
	t.Parallel()

	cfg, full := previewDijkstraPParams(t, nil)

	// Enacted on top of a row that has no genesis values.
	pp := rehydrateDijkstraRow(t, cfg, genesislessDijkstraRow(
		t, func(p *dijkstra.DijkstraProtocolParameters) {
			p.LeiosCommitteeSize = 42
			p.PerasHealingFactor = &cbor.Rat{Rat: big.NewRat(1, 3)}
		},
	))
	require.Equal(t, uint16(42), pp.LeiosCommitteeSize)
	require.Zero(t, pp.PerasHealingFactor.Cmp(big.NewRat(1, 3)))
	require.Equal(t, uint32(4000), pp.LeiosVotePeriodLength)

	// A zero enacted on a row that did take the genesis stays zero.
	full.LeiosCommitteeSize = 0
	full.MaxEndorserBlockTxsSize = 0
	raw, err := cbor.Encode(full)
	require.NoError(t, err)
	pp = rehydrateDijkstraRow(t, cfg, raw)
	require.Zero(t, pp.LeiosCommitteeSize)
	require.Zero(t, pp.MaxEndorserBlockTxsSize)
}

// A value enacted equal to its genesis-less value is not in the row's bytes, so
// it comes from the enacted updates.
func TestRehydratePersistedPParamsAppliesEnactedUpdates(t *testing.T) {
	t.Parallel()

	cfg, full := previewDijkstraPParams(t, nil)
	decode := func(raw []byte) lcommon.ProtocolParameters {
		pp, err := eras.DijkstraEraDesc.DecodePParamsFunc(raw)
		require.NoError(t, err)
		return pp
	}
	row := genesislessDijkstraRow(t, nil)
	five, zero := uint32(5), uint32(0)

	got, err := eras.RehydratePersistedPParams(
		cfg,
		decode(row),
		func() ([]dijkstra.DijkstraProtocolParameterUpdate, error) {
			return []dijkstra.DijkstraProtocolParameterUpdate{
				{MaxEndorserBlockTxsSize: &five},
				{MaxEndorserBlockTxsSize: &zero},
			}, nil
		},
	)
	require.NoError(t, err)
	pp := got.(*dijkstra.DijkstraProtocolParameters)
	require.Zero(t, pp.MaxEndorserBlockTxsSize)
	require.Equal(t, uint16(600), pp.LeiosCommitteeSize)
	require.Zero(t, pp.LeiosQuorumStakeThreshold.Cmp(big.NewRat(3, 4)))

	errRead := errors.New("read failed")
	failing := func() ([]dijkstra.DijkstraProtocolParameterUpdate, error) {
		return nil, errRead
	}
	_, err = eras.RehydratePersistedPParams(cfg, decode(row), failing)
	require.ErrorIs(t, err, errRead)

	// A row that took the genesis needs no enacted updates.
	raw, err := cbor.Encode(full)
	require.NoError(t, err)
	_, err = eras.RehydratePersistedPParams(cfg, decode(raw), failing)
	require.NoError(t, err)
}
