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

import "time"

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
	if s.score < txsubmissionPeerScoreDelayThreshold {
		return 0
	}
	return txsubmissionBackoffDuration(
		int(s.score-txsubmissionPeerScoreDelayThreshold) + 1,
	)
}
