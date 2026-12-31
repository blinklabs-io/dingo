// Copyright 2025 Blink Labs Software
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
	"context"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// Every fetch the ledger starts names the certifying ranking block, which is
// what tells the fetcher which peers hold a historical endorser block.
func TestLeiosBackfillerNamesCertifyingBlock(t *testing.T) {
	t.Parallel()
	certifiers := make(chan ocommon.Point, 2)
	b := newLeiosBackfiller(LedgerStateConfig{
		EndorserBlockProvider: func([]byte, uint64) ([]cbor.RawMessage, bool) {
			return nil, false
		},
		EndorserBlockFetcher: func(
			ctx context.Context, _ uint64, _ []byte,
		) error {
			certifier, _ := CertifyingBlock(ctx)
			certifiers <- certifier
			return nil
		},
	})
	want := ocommon.NewPoint(230, []byte("certifier"))
	ref := leiosEbRef{
		slot:     200,
		hash:     lcommon.NewBlake2b256(leiosTestHash(0xC7)),
		certSlot: want.Slot,
		certHash: string(want.Hash),
	}

	require.NoError(t, b.fetchOnce(t.Context(), ref, time.Millisecond))
	require.Equal(t, want, testutil.RequireReceive(
		t, certifiers, testutil.AsyncWait, "required fetch",
	))
	b.spawn(t.Context(), ref)
	require.Equal(t, want, testutil.RequireReceive(
		t, certifiers, testutil.AsyncWait, "background fetch",
	))
}

// Near the head the announcing and the certifying block can share a batch, and
// the bare announcement is classified first.
func TestSplitTipWaitKeepsCertifyingBlock(t *testing.T) {
	t.Parallel()
	hash := lcommon.NewBlake2b256(leiosTestHash(0xC8))
	infos := []leiosBlockInfo{
		{hash: "parent", slot: 200, announces: true, ebHash: hash},
		{hash: "certifier", prevHash: "parent", slot: 230, certifies: true},
	}
	announcements := map[string]leiosEbRef{"parent": {slot: 200, hash: hash}}
	_, tipWait := classifyEndorserBlockFetches(
		infos, announcements, 240, true, 100,
		func(leiosEbRef) bool { return false },
	)
	required, err := requiredCertifiedEndorserBlocks(infos, announcements)
	require.NoError(t, err)
	blocking, prefetch := splitTipWaitByApplyDependency(tipWait, required)
	require.Empty(t, prefetch)
	require.Equal(t, []leiosEbRef{{
		slot: 200, hash: hash, certSlot: 230, certHash: "certifier",
	}}, blocking)
}
