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

package leios

import (
	"time"

	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// EbQuorumEventType is emitted once per endorser block when collected
// verified votes meet the stake quorum and a certificate has been built.
// This is the hook for future forge-loop integration that embeds certificates
// into Dijkstra ranking block bodies.
const EbQuorumEventType event.EventType = "leios.eb_quorum"

// VoteEmittedEventType announces a locally signed prototype vote to the node
// composition layer for diffusion over LeiosNotify.
const VoteEmittedEventType event.EventType = "leios.vote_emitted"

// VoteReceivedEventType announces a newly accepted prototype vote received
// from a peer, so the node composition layer re-diffuses it over LeiosNotify
// the same way it diffuses a locally emitted vote. Without this, a vote
// reaching a relay from one peer never reaches the relay's other peers, and a
// block producer behind that relay never observes quorum.
const VoteReceivedEventType event.EventType = "leios.vote_received"

type VoteEmittedEvent struct {
	Vote lcommon.LeiosPrototypeVote
	// RelayUntil is when the vote may no longer be sent to a peer.
	RelayUntil time.Time
}

// VoteReceivedEvent carries a newly accepted peer vote and the connection
// that delivered it. The composition layer uses OriginConnKey to avoid
// diffusing the vote back over that same LeiosNotify connection.
type VoteReceivedEvent struct {
	Vote          lcommon.LeiosPrototypeVote
	OriginConnKey string
	// RelayUntil is when the vote may no longer be sent to a peer, or zero
	// when the manager has no vote timing configured.
	RelayUntil time.Time
}

// EbQuorumEvent carries the certificate built when an endorser block
// reached stake quorum.
type EbQuorumEvent struct {
	SlotNo            uint64
	EndorserBlockHash lcommon.Blake2b256
	Epoch             uint64
	// AnnouncingRbHash is the BLS signing context for prototype votes. It is
	// zero for legacy slot-plus-EB-hash votes.
	AnnouncingRbHash lcommon.Blake2b256
	Certificate      *lcommon.LeiosEbCertificate
	VerifiedStake    uint64 // stake of signature-verified votes
	ObservedStake    uint64 // stake of all membership-valid votes
	TotalActiveStake uint64 // quorum denominator
}
