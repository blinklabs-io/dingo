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
	"context"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// blockingProposalsDB parks the hardfork-initiation stability scan inside its
// first database read until released.
type blockingProposalsDB struct {
	ledgerdb.LedgerDB
	entered chan struct{}
	release chan struct{}
}

func (b blockingProposalsDB) GetActiveGovernanceProposals(
	ctx context.Context,
	epoch uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return b.LedgerDB.GetActiveGovernanceProposals(ctx, epoch, txn)
}

// Close must not return while the asynchronous stability scan is still
// reading, because the owner closes the database as soon as Close returns.
func TestCloseWaitsForHardForkInitiationStabilityScan(t *testing.T) {
	t.Parallel()

	ls, _ := stabilityFixtureLedgerState(t, 9 /* bootstrap */)
	blocker := blockingProposalsDB{
		LedgerDB: ls.ledgerDB(),
		entered:  make(chan struct{}, 1),
		release:  make(chan struct{}),
	}
	ls.ldb = blocker
	ls.currentTip = ochainsync.Tip{
		Point: ocommon.NewPoint(
			stabilityFixtureVotingDeadline,
			[]byte("tip"),
		),
	}
	var released bool
	release := func() {
		if !released {
			released = true
			close(blocker.release)
		}
	}
	defer release() // runs before any teardown, so a failure cannot hang

	ls.evaluateHardForkInitiationStability(context.Background())
	testutil.RequireReceive(
		t, blocker.entered, testutil.AsyncWait,
		"stability scan never reached its database read",
	)

	closed := make(chan error, 1)
	go func() { closed <- ls.Close() }()
	require.Never(t, func() bool {
		select {
		case err := <-closed:
			closed <- err
			return true
		default:
			return false
		}
	}, 200*time.Millisecond, 5*time.Millisecond,
		"Close returned while the stability scan was still reading")

	release()
	require.NoError(t, testutil.RequireReceive(
		t, closed, testutil.AsyncWait, "Close did not return after the scan",
	))
}
