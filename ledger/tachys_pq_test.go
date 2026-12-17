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
	"encoding/hex"
	"testing"

	nodeconsensus "github.com/blinklabs-io/dingo/consensus"
	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// tachysPQLedger returns a ledger whose mark snapshot for epochID holds one
// pool, poolHex, with all the stake.
func tachysPQLedger(t *testing.T, epochID uint64, poolHex string) *LedgerState {
	t.Helper()
	db := fxOpenDB(t)
	snapshotEpoch := praos.StakeSnapshotEpoch(epochID)
	require.NoError(t, seedDB(t, db).SavePoolStakeSnapshots(
		[]*models.PoolStakeSnapshot{
			markSnapshot(t, snapshotEpoch, poolHex, oneTrillion),
		},
		nil,
	))
	require.NoError(t, seedDB(t, db).SaveEpochSummary(
		epochSummary(snapshotEpoch, oneTrillion),
		nil,
	))
	ls := &LedgerState{db: db, currentEpoch: models.Epoch{EpochId: epochID}}
	fxAttachLedgerDB(t, ls)
	ls.publishSnapshotsLocked()
	return ls
}

// The pool ID of a post-quantum header is the hash of its cold key object,
// not of the 32-byte stand-in the header decodes into, and the era is
// Dijkstra. The public schedule must authorize the header on both counts.
func TestTachysAuthorizesPostQuantumDijkstraHeader(t *testing.T) {
	t.Parallel()

	const epochID = uint64(3)
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 300)
	poolID := common.Blake2b224Hash(k.Issuer)
	ls := tachysPQLedger(t, epochID, hex.EncodeToString(poolID[:]))

	err := ls.verifyTachysLeaderEligibility(
		t.Context(), block, epochID, ls.epochCacheSnapshot(),
		electingSnapshot{}, make([]byte, common.Blake2b256Size),
	)
	require.NoError(t, err)
}

// A post-quantum header from a pool that does not hold the slot is rejected
// by the schedule, not by an earlier guard.
func TestTachysRejectsPostQuantumHeaderFromUnscheduledPool(t *testing.T) {
	t.Parallel()

	const epochID = uint64(3)
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlock(t, k, 300)
	ls := tachysPQLedger(t, epochID, ssPool1Hex)

	err := ls.verifyTachysLeaderEligibility(
		t.Context(), block, epochID, ls.epochCacheSnapshot(),
		electingSnapshot{}, make([]byte, common.Blake2b256Size),
	)
	require.ErrorContains(t, err, "not the scheduled Tachys leader")
}

// Blockfetch verifies fetched headers through the state-verification entry
// point, which must apply the selected provider's authorization. Under
// Tachys that is the public schedule, so a header from a pool that does not
// hold the slot is refused for that reason and not for failing a private VRF
// threshold the header never carried.
func TestHeaderStateVerificationAppliesTheTachysSchedule(t *testing.T) {
	t.Parallel()

	const epochID = uint64(3)
	k := testutil.NewPQKeys(t)
	block := testutil.PQBlockVRFFree(t, k, 300)
	ls := tachysPQLedger(t, epochID, ssPool1Hex)
	ls.config.Consensus = nodeconsensus.NewTachysVRFFreeProvider()
	ls.epochCache = []models.Epoch{{
		EpochId:       epochID,
		StartSlot:     300,
		LengthInSlots: 100,
		Nonce:         make([]byte, common.Blake2b256Size),
	}}
	ls.publishSnapshotsLocked()

	err := ls.verifyBlockHeaderStateWithCache(
		t.Context(), block, epochID, ls.epochCacheSnapshot(), false,
	)
	require.ErrorContains(t, err, "not the scheduled Tachys leader")
}

// A header under operational certificate reuse carries the pool key hash and
// no cold key, so the schedule must resolve its pool from the header rather
// than from the issuer stand-in.
func TestTachysAuthorizesAnAuthlessReuseHeader(t *testing.T) {
	t.Parallel()

	const epochID = uint64(3)
	k := testutil.NewPQKeys(t)
	block := testutil.PQReuseBlockVRFFree(t, k, k.OpCert, 300, nil, false)
	poolID := k.PoolKeyHash()
	ls := tachysPQLedger(t, epochID, hex.EncodeToString(poolID[:]))

	err := ls.verifyTachysLeaderEligibility(
		t.Context(), block, epochID, ls.epochCacheSnapshot(),
		electingSnapshot{}, make([]byte, common.Blake2b256Size),
	)
	require.NoError(t, err)
}
