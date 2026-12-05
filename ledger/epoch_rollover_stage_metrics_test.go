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
	"context"
	"errors"
	"math"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/eras"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestEpochRolloverStageRecordsBoundaryTransaction drives a real epoch
// boundary through ledgerProcessBlocksFromSource and requires the
// epoch_rollover stage to record it. The epoch-boundary stall is the boundary
// transaction itself (reward application and the governance tally run inside
// processEpochRollover), which none of the per-block stages time.
func TestEpochRolloverStageRecordsBoundaryTransaction(t *testing.T) {
	t.Parallel()

	ls, _, firstShelley := newByronShelleyBoundaryLedger(t)

	results := make(chan readChainResult, 1)
	results <- readChainResult{blocks: []gledger.Block{firstShelley}}
	close(results)

	require.NoError(t, ls.ledgerProcessBlocksFromSource(
		context.Background(),
		results,
	))
	require.Equal(t, eras.ShelleyEraDesc.Id, ls.currentEra.Id)

	count, sum := blockStageSampleCount(
		t,
		&ls.metrics,
		blockStageEpochRollover,
	)
	assert.Equal(
		t,
		uint64(1),
		count,
		"one boundary crossing must record exactly one epoch_rollover sample",
	)
	assert.Positive(t, sum)
	assert.Equal(
		t,
		sum,
		math.Float64frombits(ls.metrics.blockStageEpochRolloverMax.Load()),
		"the running maximum must hold the only recorded rollover",
	)
}

// TestEpochRolloverStageRecordsFailedRollover requires a rollover that fails
// to be timed too: block application was blocked for its whole duration
// either way. It forces the failure the same way as
// TestByronShelleyBoundaryClosesReadResultDoneOnEpochRolloverFailure.
func TestEpochRolloverStageRecordsFailedRollover(t *testing.T) {
	t.Parallel()

	ls, _, firstShelley := newByronShelleyBoundaryLedger(t)

	results := make(chan readChainResult, 1)
	results <- readChainResult{
		blocks: []gledger.Block{firstShelley},
		done:   make(chan struct{}),
	}
	close(results)

	injected := errors.New("failed to store the next epoch")
	ls.ldb = observedBoundaryStore{
		LedgerDB: ls.ledgerDB(),
		beforeEpochWrite: func() error {
			count, _ := blockStageSampleCount(t, &ls.metrics, blockStageEpochRollover)
			assert.Zero(t, count, "rollover must still be in progress when its epoch is written")
			return injected
		},
	}

	err := ls.ledgerProcessBlocksFromSource(t.Context(), results)
	require.ErrorIs(t, err, injected)
	require.ErrorContains(t, err, "process epoch rollover")

	count, _ := blockStageSampleCount(
		t,
		&ls.metrics,
		blockStageEpochRollover,
	)
	assert.Equal(
		t,
		uint64(1),
		count,
		"a failed rollover must still record its epoch_rollover sample",
	)
}
