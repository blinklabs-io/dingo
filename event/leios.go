// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package event

// LeiosVotingRoundChangedEventType signals that local voting has processed
// a change to its admitted ranking header. Consumers may retry speculative
// validation that arrived before that admission was processed.
const LeiosVotingRoundChangedEventType EventType = "leios.voting_round_changed"

// LeiosVotingRoundChangedEvent identifies the admitted ranking header.
type LeiosVotingRoundChangedEvent struct {
	Slot uint64
	Hash []byte
}
