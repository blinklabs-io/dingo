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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// A Byron fork candidate is validated against the PBFT state at its
// intersection before the selected chain is rolled back: a suffix whose
// issuer exceeds the signature threshold must be rejected, and one within it
// accepted.
func TestForkCandidateValidationEnforcesByronPBFTState(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		blocks  int
		wantErr string
	}{
		{"issuer within the signature threshold", 1, ""},
		{"issuer over the signature threshold", 2, "signature threshold"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newByronUpdateBlockfetchChain(t)
			// The ancestor is applied, so the state at the intersection
			// already holds one block by the issuer.
			ancestor := c.signedBlock(
				t, 6, 1, lcommon.NewBlake2b256(c.parent.Hash),
				byronUpdatePayload(nil), false,
			)
			c.deliver(t, ancestor)
			done, cancel := c.startApply(t)
			defer cancel()
			testutil.WaitForCondition(t, func() bool {
				return string(c.ls.Tip().Point.Hash) ==
					string(ancestor.Hash().Bytes())
			}, 20*time.Second, "ledger tip must reach the ancestor")
			cancel()
			<-done

			prev := ancestor.Hash()
			var blocks []gledger.Block
			for i := range tc.blocks {
				block := c.signedBlock(
					t, uint64(7+i), uint64(2+i), prev,
					byronUpdatePayload(nil), false,
				)
				prev = block.Hash()
				blocks = append(blocks, block)
			}
			point := ocommon.NewPoint(
				ancestor.SlotNumber(), ancestor.Hash().Bytes(),
			)
			err := c.ls.validateForkCandidate(
				t.Context(),
				point,
				ochainsync.Tip{
					Point:       point,
					BlockNumber: ancestor.BlockNumber(),
				},
				blocks,
				nil,
			)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
