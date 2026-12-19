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
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTxsubmissionPeerScoreAcceptedReducesBeforeRejectedPenalty(t *testing.T) {
	t.Parallel()
	s := txsubmissionPeerScore{score: 3}
	s.observeBatch(2, 2)
	assert.InDelta(t, 3.0, s.score, 1e-9)

	s = txsubmissionPeerScore{score: 1}
	s.observeBatch(5, 2)
	assert.InDelta(t, 2.0, s.score, 1e-9,
		"reward beyond the existing score is discarded, not banked")
}

func TestTxsubmissionPeerScoreBounds(t *testing.T) {
	t.Parallel()
	var s txsubmissionPeerScore
	s.observeBatch(100, 0)
	assert.Zero(t, s.score)
	s.observeBatch(0, 1000)
	assert.InDelta(t, txsubmissionPeerScoreMax, s.score, 1e-9)
}

func TestTxsubmissionPeerScoreClaimDelay(t *testing.T) {
	t.Parallel()
	var s txsubmissionPeerScore
	assert.Zero(t, s.claimDelay())
	s.observeBatch(0, 4)
	assert.Zero(t, s.claimDelay(), "below the threshold")
	s.observeBatch(0, 1)
	assert.Equal(t, txsubmissionBaseBackoff, s.claimDelay())
	s.observeBatch(0, 1)
	assert.Equal(t, 2*txsubmissionBaseBackoff, s.claimDelay())
	s.observeBatch(0, 1000)
	assert.Equal(t, txsubmissionMaxBackoff, s.claimDelay())
	s.observeBatch(1000, 0)
	assert.Zero(t, s.claimDelay(), "accepted transactions restore priority")
}

func TestTxsubmissionRejectionCountsAgainstPeer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"validation failure", errors.New("bad tx"), true},
		{"wrapped validation failure", fmt.Errorf("wrap: %w", errors.New("bad tx")), true},
		{"nil", nil, false},
		{"mempool full", fmt.Errorf("wrap: %w", &mempool.MempoolFullError{}), false},
		{"cancelled", context.Canceled, false},
		{"deadline", fmt.Errorf("wrap: %w", context.DeadlineExceeded), false},
		{"admission stopped", errTxsubmissionAdmissionStopped, false},
		{"retries exhausted", errTxsubmissionAdmissionRetriesExhausted, false},
		{"mempool unavailable", errTxsubmissionMempoolUnavailable, false},
		{"local mempool unavailable", errLocalTxSubmissionMempoolUnavailable, false},
		{"mempool stopped", mempool.ErrMempoolStopped, false},
		{"input resolution", fmt.Errorf("wrap: %w", mempool.ErrInputResolution), false},
		{"nil validator", mempool.ErrNilValidator, false},
		{"applied lookup", fmt.Errorf("wrap: %w", mempool.ErrAppliedLookup), false},
		{"pending state moved", mempool.ErrPendingStateMoved, false},
		{"already applied", mempool.ErrTransactionAlreadyApplied, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, txsubmissionRejectionCountsAgainstPeer(tc.err))
		})
	}
}

// TestTxSubmissionServerInitDelaysPeerWithRejectedOffers drives the pull loop
// over a real session: once enough of the peer's offers are rejected, node A
// must wait before its next RequestTxIds.
func TestTxSubmissionServerInitDelaysPeerWithRejectedOffers(t *testing.T) {
	t.Parallel()

	fixtures := txsubmissionTestFixtures(t)
	var (
		mu       sync.Mutex
		requests []time.Time
	)
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		validatorA:          txsubmissionRejectAllValidator{},
		peerScoreThresholdA: 2,
		onBlockingNextTxB: func() {
			mu.Lock()
			defer mu.Unlock()
			requests = append(requests, time.Now())
		},
	})
	defer h.close(t)

	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	// All fixtures arrive in the first reply and are rejected together, which
	// passes the threshold, so the second request is the first one the delay
	// applies to.
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(requests) >= 2
	}, 10*time.Second, 10*time.Millisecond)
	mu.Lock()
	gap := requests[1].Sub(requests[0])
	mu.Unlock()
	assert.GreaterOrEqual(t, gap, txsubmissionBaseBackoff,
		"second request must wait out the claim delay")
}

type txsubmissionRejectAllValidator struct{}

func (txsubmissionRejectAllValidator) ValidateTx(gledger.Transaction) error {
	return errors.New("txsubmissionRejectAllValidator: rejected")
}

func (v txsubmissionRejectAllValidator) ValidateTxWithOverlay(
	tx gledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	return v.ValidateTx(tx)
}

// txsubmissionFailingAppliedLookupValidator rejects every transaction and
// fails the read that tells whether the ledger already applied it.
type txsubmissionFailingAppliedLookupValidator struct {
	txsubmissionRejectAllValidator
}

func (v txsubmissionFailingAppliedLookupValidator) WithResolvingTxValidationSession(
	_ context.Context,
	fn func(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		func() bool,
		func(func() error) (bool, error),
		func([]models.UtxoId) ([]models.Utxo, error),
		func([]byte) (bool, error),
	) error,
) error {
	return fn(
		v.ValidateTxWithOverlay,
		func() bool { return true },
		func(commit func() error) (bool, error) { return true, commit() },
		nil,
		func([]byte) (bool, error) {
			return false, errors.New("storage read failed")
		},
	)
}

func TestPeerSubmissionAppliedLookupFailureDoesNotCountAgainstPeer(t *testing.T) {
	t.Parallel()
	fixture := txsubmissionTestFixtures(t)[0]
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		validatorA: txsubmissionFailingAppliedLookupValidator{},
	})
	defer h.close(t)

	err := h.mA.AddTransaction(
		mempool.WithPeerSubmission(t.Context()),
		txsubmissionRelayTestEraId,
		fixture.body,
	)
	require.ErrorIs(t, err, mempool.ErrAppliedLookup)
	assert.False(t, txsubmissionRejectionCountsAgainstPeer(err))
}
