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
	"time"

	"github.com/blinklabs-io/dingo/mempool"
)

const (
	// txsubmissionPeerScoreRejectPenalty is added to a peer's score for each
	// transaction it offered that the mempool permanently rejected.
	txsubmissionPeerScoreRejectPenalty = 1.0
	// txsubmissionPeerScoreAcceptReward is removed from a peer's score for
	// each transaction it offered that the mempool accepted.
	txsubmissionPeerScoreAcceptReward = 1.0
	// txsubmissionPeerScoreMax bounds the score so a peer that turns honest
	// recovers after a bounded number of accepted transactions.
	txsubmissionPeerScoreMax = 50.0
	// txsubmissionPeerScoreDelayThreshold is the score at which the peer's
	// claim priority starts to drop.
	txsubmissionPeerScoreDelayThreshold = 5.0
)

// txsubmissionPeerScore tracks how often one peer's offered transactions are
// rejected. A higher score is worse. It is owned by a single connection's pull
// loop and is not safe for concurrent use.
type txsubmissionPeerScore struct {
	score float64
	// threshold overrides txsubmissionPeerScoreDelayThreshold when non-zero.
	threshold float64
}

// observeBatch folds the admission outcomes of one reply into the score.
// Accepted transactions reduce the existing score before the batch's
// rejections are added, so a batch that is mostly valid cannot be penalised
// for its few failures more than the peer's history already warrants.
func (s *txsubmissionPeerScore) observeBatch(accepted, rejected int) {
	s.score -= float64(accepted) * txsubmissionPeerScoreAcceptReward
	if s.score < 0 {
		s.score = 0
	}
	s.score += float64(rejected) * txsubmissionPeerScoreRejectPenalty
	if s.score > txsubmissionPeerScoreMax {
		s.score = txsubmissionPeerScoreMax
	}
}

// claimDelay is how long the pull loop waits before asking the peer for its
// next transaction IDs. It is zero below the threshold and then follows the
// existing exponential backoff, capped at txsubmissionMaxBackoff, so a peer
// whose offers keep being rejected is polled later than peers whose offers
// are accepted.
func (s *txsubmissionPeerScore) claimDelay() time.Duration {
	threshold := s.threshold
	if threshold == 0 {
		threshold = txsubmissionPeerScoreDelayThreshold
	}
	if s.score < threshold {
		return 0
	}
	return txsubmissionBackoffDuration(int(s.score-threshold) + 1)
}

// txsubmissionRejectionCountsAgainstPeer reports whether a failed admission is
// attributable to the offered transaction. Cancellation, a full mempool, a stopped or missing
// mempool or validator, a failed input or applied-transaction read and a moved pending state say
// nothing about the peer, so they must not lower its priority.
func txsubmissionRejectionCountsAgainstPeer(err error) bool {
	if err == nil {
		return false
	}
	// Capacity pressure is local. A transaction too large for the mempool
	// ever to admit is counted separately where that is established.
	if _, full := errors.AsType[*mempool.MempoolFullError](err); full {
		return false
	}
	return !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, errTxsubmissionAdmissionStopped) &&
		!errors.Is(err, errTxsubmissionAdmissionRetriesExhausted) &&
		!errors.Is(err, errTxsubmissionMempoolUnavailable) &&
		!errors.Is(err, errLocalTxSubmissionMempoolUnavailable) &&
		!errors.Is(err, mempool.ErrMempoolStopped) &&
		!errors.Is(err, mempool.ErrInputResolution) &&
		!errors.Is(err, mempool.ErrNilValidator) &&
		!errors.Is(err, mempool.ErrAppliedLookup) &&
		!errors.Is(err, mempool.ErrPendingStateMoved) &&
		!errors.Is(err, mempool.ErrTransactionAlreadyApplied)
}
