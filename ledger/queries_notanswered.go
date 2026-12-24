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
	"errors"
	"fmt"
)

// ErrQueryNotAnswered identifies a query Dingo decodes but does not answer
// because a faithful reply needs state it does not hold. A wrong answer would
// be taken for the node's, so the query fails instead. LocalStateQuery has no
// failure reply to a query, so the failure ends the client's session; the
// error names the query and what is missing so the connection log explains it.
var ErrQueryNotAnswered = errors.New("query not answered")

// queryNotAnswered builds the ErrQueryNotAnswered error for a query, naming
// it as the protocol does and the state it needs.
func queryNotAnswered(name, missing string) error {
	return fmt.Errorf("%w: %s needs %s", ErrQueryNotAnswered, name, missing)
}

const (
	// missingStabilityWindow is what GetGovState reports when the node
	// configuration gives no stability window to place the slot after which
	// the next epoch's parameters are definite.
	missingStabilityWindow = "the stability window, which the node " +
		"configuration does not give"
	// missingDormantEpochs is what GetGovState reports when the DRep
	// dormancy streak as the boundary left it is not known.
	missingDormantEpochs = "the DRep dormancy streak of the boundary, " +
		"which a proposal submitted since reset"
	// missingBoundaryPoolSnapshot is what GetGovState reports while the
	// boundary's mark pool snapshot is still being written.
	missingBoundaryPoolSnapshot = "the mark pool stake snapshot of the " +
		"boundary that opened the epoch, which is still being written"
	// missingBoundaryPoolDelegators is what the pulser pool distribution
	// queries report for a boundary distribution recorded with every
	// registered pool once the epoch's mark rows, which tell the pools with
	// delegators, are no longer held.
	missingBoundaryPoolDelegators = "the mark pool stake snapshot of the " +
		"boundary that opened the epoch, to tell which recorded pools " +
		"have delegators, which is no longer held"
	// missingEpochState is the whole ledger state the debug queries return.
	missingEpochState = "the whole epoch state in the ledger's encoding, " +
		"which is not held in that form"
)
