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

package metadata

import "github.com/blinklabs-io/dingo/database/types"

// GovernanceRatifyTallyStore records, for each epoch boundary, the tally of
// every active proposal and RATIFY's verdict on the ones it evaluated. It is an optional capability
// of a metadata store, written by the IndexerDB's deriver.
type GovernanceRatifyTallyStore interface {
	// SaveGovernanceRatifyTallies replaces epoch's tallies with tallies,
	// dated at boundarySlot, the slot that opens epoch.
	SaveGovernanceRatifyTallies(
		epoch uint64,
		boundarySlot uint64,
		tallies []GovernanceRatifyTally,
		txn types.Txn,
	) error
}

// GovernanceRatifyTally is one active proposal's tally at a boundary.
type GovernanceRatifyTally struct {
	// ProposalID is the governance_proposal row the tally is for.
	ProposalID uint
	// Evaluated reports whether RATIFY held the proposal to its
	// thresholds. The groups' Threshold and Met are meaningful only when
	// it did, and Met is stored as NULL otherwise.
	Evaluated bool
	// Accepted reports whether RATIFY accepted the proposal: every group
	// met its threshold and the action's enactment precondition held.
	Accepted bool
	// Reason is why RATIFY did not accept the proposal, or did not
	// evaluate it, empty when it accepted it.
	Reason string
	DRep   GovernanceRatifyGroupTally
	SPO    GovernanceRatifyGroupTally
	// CC counts committee members rather than lovelace.
	CC GovernanceRatifyGroupTally
}

// GovernanceRatifyGroupTally is one voter group's part of a tally.
type GovernanceRatifyGroupTally struct {
	Yes     uint64
	No      uint64
	Abstain uint64
	// Denominator is the group's active total less its abstentions, the
	// divisor of its yes ratio.
	Denominator uint64
	// Threshold is the ratio the yes ratio was held to, as a reduced
	// fraction such as "67/100", or empty when the group does not gate
	// the action.
	Threshold string
	Met       bool
}
