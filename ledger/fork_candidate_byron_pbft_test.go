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
	"math/big"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/byronupdate"
	"github.com/blinklabs-io/dingo/ledger/eras"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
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

// A Byron fork candidate is measured against the protocol parameters the
// update state adopted at the point each block applies, as block application
// does, and not against Byron genesis: a block whose header exceeds an
// adopted limit is rejected before the selected chain is rolled back.
func TestForkCandidateValidationUsesAdoptedByronParameters(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		// headerLimit returns the adopted maximum header size for a header
		// of the given size.
		headerLimit func(headerSize int64) int64
		wantErr     string
	}{
		{
			"header at the adopted limit",
			func(size int64) int64 { return size },
			"",
		},
		{
			"header over the adopted limit",
			func(size int64) int64 { return size - 1 },
			"exceeds maxHeaderSize",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newByronUpdateBlockfetchChain(t)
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

			candidate := c.signedBlock(
				t, 7, 2, ancestor.Hash(), byronUpdatePayload(nil), false,
			)
			// Genesis allows a 2 MB header; the update state adopted a
			// limit at or just under the candidate's header.
			genesis, err := c.ls.byronGenesisProtocolParameters()
			require.NoError(t, err)
			adopted := genesis.Clone()
			adopted.MaxHeaderSize = big.NewInt(
				tc.headerLimit(int64(len(candidate.Header().Cbor()))),
			)
			config, err := c.ls.byronPBFTConfig()
			require.NoError(t, err)
			state, err := newByronPBFTState(config, adopted)
			require.NoError(t, err)
			state.update = state.update.Advance(0, 0)
			c.ls.Lock()
			c.ls.byronPBFT.state = state
			c.ls.byronPBFT.tip = ocommon.NewPoint(
				ancestor.SlotNumber(), ancestor.Hash().Bytes(),
			)
			c.ls.byronPBFT.initialized = true
			c.ls.publishSnapshotsLocked()
			c.ls.Unlock()

			point := ocommon.NewPoint(
				ancestor.SlotNumber(), ancestor.Hash().Bytes(),
			)
			err = c.ls.validateForkCandidate(
				t.Context(),
				point,
				ochainsync.Tip{
					Point:       point,
					BlockNumber: ancestor.BlockNumber(),
				},
				[]gledger.Block{candidate},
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

// A fork candidate that leaves Byron is held to the same gate as block
// application: the Byron update state holds no stable candidate for the next
// era's protocol version, so a boundary block leaving Byron must be rejected
// before the selected chain is rolled back.
func TestForkCandidateValidationRejectsUnadoptedByronShelleyBoundary(
	t *testing.T,
) {
	t.Parallel()

	c := newByronUpdateBlockfetchChain(t)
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

	// Epoch 0 spans slots 0-99, so a block at slot 150 opens a later epoch.
	boundary := &envelopeTestBlock{
		header: &envelopeTestHeader{
			cbor:   []byte{0x80},
			slot:   150,
			number: ancestor.BlockNumber() + 1,
			era:    shelley.EraShelley,
		},
		cbor: []byte{0x80},
	}
	point := ocommon.NewPoint(ancestor.SlotNumber(), ancestor.Hash().Bytes())
	err := c.ls.validateForkCandidate(
		t.Context(),
		point,
		ochainsync.Tip{Point: point, BlockNumber: ancestor.BlockNumber()},
		[]gledger.Block{boundary},
		nil,
	)
	var notAdopted byronupdate.TransitionNotAdoptedError
	require.ErrorAs(t, err, &notAdopted)
}

// A Byron block extending a post-Byron intersection is rejected on era order
// before any Byron PBFT state is read: the intersection holds no Byron tip to
// rebuild that state at, and a rebuild would walk the stored chain for a
// candidate that block validation refuses anyway.
func TestForkCandidateValidationRejectsByronBlockAfterPostByronAncestor(
	t *testing.T,
) {
	t.Parallel()

	c := newByronUpdateBlockfetchChain(t)
	// The ancestor is a Shelley block in a Shelley epoch that follows the
	// Byron epoch holding the stored parent.
	ancestorRaw := chain.RawBlock{
		Slot:        120,
		Hash:        testHashBytes("post-byron-ancestor"),
		BlockNumber: c.parent.BlockNumber + 1,
		Type:        uint(gledger.BlockTypeShelley),
		PrevHash:    c.parent.Hash,
		Cbor:        []byte{0x80},
	}
	require.NoError(
		t,
		c.ls.chain.AddRawBlocks(t.Context(), []chain.RawBlock{ancestorRaw}),
	)
	require.NoError(t, seedDB(t, c.ls.db).SetEpoch(
		100, 1, nil, nil, nil, nil, eras.ShelleyEraDesc.Id, 1_000, 100, nil,
	))
	require.NoError(t, seedBlockNonce(
		t, c.ls.db, ancestorRaw.Hash, ancestorRaw.Slot,
		testHashBytes("post-byron-ancestor-nonce"), true, nil,
	))
	ancestor := ocommon.NewPoint(ancestorRaw.Slot, ancestorRaw.Hash)
	c.ls.Lock()
	c.ls.currentTip = ochainsync.Tip{
		Point: ancestor, BlockNumber: ancestorRaw.BlockNumber,
	}
	fxJournalChain(t, c.ls)
	c.ls.Unlock()

	candidate := c.signedBlock(
		t, 121, ancestorRaw.BlockNumber+1,
		lcommon.NewBlake2b256(ancestorRaw.Hash),
		byronUpdatePayload(nil), false,
	)
	err := c.ls.validateForkCandidate(
		t.Context(),
		ancestor,
		ochainsync.Tip{Point: ancestor, BlockNumber: ancestorRaw.BlockNumber},
		[]gledger.Block{candidate},
		nil,
	)
	require.ErrorIs(t, err, chain.ErrEraRegression)
}
