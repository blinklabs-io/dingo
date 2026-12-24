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
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// LeiosVoteHandler is the vote collection/serving surface the Leios
// protocol handlers delegate to. It is implemented by the
// ledger/leios.VoteManager and assigned post-construction from node
// wiring, like the other Ouroboros component dependencies. Handlers
// nil-check it so the protocols stay functional (receive-and-log only)
// when vote management is not wired.
type LeiosVoteHandler interface {
	// HandleVote validates and stores a CIP-0164 vote received from a
	// peer, resolving its election from the announcing ranking block.
	HandleVote(connKey string, vote lcommon.LeiosVote) error
	// HandleLegacyVote validates and stores a vote in the earlier draft
	// shape that LeiosNotify offers may still carry.
	HandleLegacyVote(connKey string, vote lcommon.LeiosLegacyVote) error
	HandlePrototypeVote(connKey string, vote lcommon.LeiosPrototypeVote) error
	ObserveAnnouncement(slot uint64, rbHash, ebHash lcommon.Blake2b256)
	// ObserveAnnouncementArrival records when a ranking-block header whose
	// cryptography this node verified reached it on LeiosNotify, so the
	// vote gate times L_hdr from the earliest authenticated arrival. It
	// never arms a vote.
	ObserveAnnouncementArrival(
		slot uint64,
		rbHash, ebHash lcommon.Blake2b256,
		arrivedAt time.Time,
	)
	// NextVotes blocks until count votes not originating from connKey
	// are available and returns exactly count votes. done aborts the
	// wait (e.g. protocol shutdown).
	NextVotes(
		done <-chan struct{},
		connKey string,
		count uint64,
	) ([]lcommon.LeiosVote, error)
	// VotesByIds returns raw CBOR for the requested votes, omitting
	// unknown ids.
	VotesByIds(ids []lcommon.LeiosVoteId) []cbor.RawMessage
	// HandleValidatedEndorserBlock triggers local vote emission for an
	// endorser block validated against the named ranking block.
	HandleValidatedEndorserBlock(
		slot uint64,
		rbHash, ebHash lcommon.Blake2b256,
	)
	// RemoveConnection drops per-connection vote serving state.
	RemoveConnection(connKey string)
}

// LeiosVoteValidationProvider optionally bounds background vote validation.
// Synchronous certificate and ledger application validation do not use it.
type LeiosVoteValidationProvider interface {
	VoteValidationContext(context.Context, uint64, lcommon.Blake2b256) (
		context.Context, context.CancelFunc, error,
	)
}
