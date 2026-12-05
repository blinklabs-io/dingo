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

package models

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A proposal removed with a sibling's enactment, or with an expired parent,
// carries an ExpiredEpoch mark inside its lifetime; only a proposal whose
// lifetime lapsed expired.
func TestGovernanceProposalLedgerExpiredEpoch(t *testing.T) {
	t.Parallel()
	epoch := func(e uint64) *uint64 { return &e }
	for name, tc := range map[string]struct {
		expired *uint64
		want    *uint64
	}{
		"active":                            {nil, nil},
		"removed in lifetime":               {epoch(736), nil},
		"removed at last epoch of lifetime": {epoch(758), nil},
		"lifetime lapsed":                   {epoch(759), epoch(759)},
	} {
		p := GovernanceProposal{ExpiresEpoch: 758, ExpiredEpoch: tc.expired}
		require.Equal(t, tc.want, p.LedgerExpiredEpoch(), name)
	}
}
