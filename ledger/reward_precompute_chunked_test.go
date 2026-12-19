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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// chunkedFixtureCredential deterministically derives a unique 28-byte
// credential or pool-key hash from a domain tag and index, so a multi-pool
// fixture can mint as many distinct hashes as it needs without collisions.
// runChunkedStakeRewardPrecompute runs the chunked precompute for one round
// and drops the handled flag.
func (ls *LedgerState) runChunkedStakeRewardPrecompute(
	newEpoch uint64,
	capturedSlot uint64,
	boundarySlot uint64,
) error {
	_, err := ls.runChunkedStakeRewardPrecomputeRound(
		newEpoch, capturedSlot, boundarySlot, ls.rewardInputVersion(),
	)
	return err
}

// fenceRewardPrecompute invalidates a test's background attempt.
func (ls *LedgerState) fenceRewardPrecompute() {
	ls.rewardPrecomputeWriteMu.Lock()
	ls.rewardPrecomputeFence.Add(1)
	ls.rewardPrecomputeWriteMu.Unlock()
}

type rewardPrecomputeReadDB struct {
	ledgerdb.LedgerDB
	afterBegin func()
}

func (db rewardPrecomputeReadDB) Begin(
	ctx context.Context,
	readWrite bool,
) ledgerdb.Txn {
	txn := db.LedgerDB.Begin(ctx, readWrite)
	if !readWrite {
		db.afterBegin()
	}
	return txn
}

type rewardPrecomputeReadHost struct {
	engineHost
	db ledgerdb.LedgerDB
}

func (h rewardPrecomputeReadHost) LedgerDB() ledgerdb.LedgerDB { return h.db }

func TestChunkedRewardPrecomputeRejectsEarlierReadView(t *testing.T) {
	t.Parallel()
	const firstChunkPools = 100
	ls, db := seedMultiPoolRewardPrecomputeFixture(t, firstChunkPools+1, 2, 7)
	host := rewardPrecomputeReadHost{
		engineHost: engineHost{ls: ls},
		db: rewardPrecomputeReadDB{
			LedgerDB: ls.ledgerDB(),
			// Simulate the generation change of a rollback while the
			// read view opens, keeping its mark snapshot unchanged.
			afterBegin: func() { ls.rewardInputGeneration.Add(2) },
		},
	}
	engine := epochengine.New(epochengine.Config{
		Logger:                      ls.config.Logger,
		CardanoNodeConfig:           ls.config.CardanoNodeConfig,
		RewardUpdateStabilityWindow: ls.rewardUpdateWindowOverride,
	}, host)
	const (
		newEpoch     = uint64(4)
		capturedSlot = uint64(200)
		boundarySlot = uint64(1_200)
	)
	stale, ok, err := engine.ResolveStakeRewardPrecomputeRound(
		newEpoch, capturedSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	done, err := ls.stakeRewardPrecomputeChunkStep(stale)
	require.NoError(t, err)
	require.True(t, done)
	outputs, err := seedDB(t, db).GetRewardPoolOutputs(stale.Epochs.Snapshot, nil)
	require.NoError(t, err)
	require.Empty(t, outputs)

	current, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, capturedSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	done, err = ls.stakeRewardPrecomputeChunkStep(current)
	require.NoError(t, err)
	require.False(t, done)
	outputs, err = seedDB(t, db).GetRewardPoolOutputs(current.Epochs.Snapshot, nil)
	require.NoError(t, err)
	require.Len(t, outputs, firstChunkPools)
}

func TestBackgroundRewardPrecomputeLeavesWritesToBoundary(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"chunked", "single pass"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ls, db := seedRewardPrecomputeTimingState(t, 7)
			const (
				newEpoch     = uint64(4)
				capturedSlot = uint64(200)
				boundarySlot = uint64(1_200)
			)
			run := func() {
				switch mode {
				case "chunked":
					round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
						newEpoch, capturedSlot, boundarySlot,
					)
					require.NoError(t, err)
					require.True(t, ok)
					_, err = ls.stakeRewardPrecomputeChunkStep(round)
					require.NoError(t, err)
				case "single pass":
					require.NoError(t, ls.precomputeStakeRewardsSinglePass(
						newEpoch, capturedSlot, boundarySlot, ls.rewardInputVersion(),
					))
				}
			}
			release := ls.beginRewardPrecomputeBoundary()
			t.Cleanup(release)
			run()
			outputs, err := seedDB(t, db).GetRewardPoolOutputs(1, nil)
			require.NoError(t, err)
			require.Empty(t, outputs)

			release()
			run()
			outputs, err = seedDB(t, db).GetRewardPoolOutputs(1, nil)
			require.NoError(t, err)
			require.Len(t, outputs, 1)
		})
	}
}

func chunkedFixtureCredential(domain byte, index uint64) []byte {
	hash := make([]byte, 28)
	hash[0] = domain
	binary.BigEndian.PutUint64(hash[20:], index)
	return hash
}

// rewardTestPoolLimit pins the production limit in the fixture assertions.
const rewardTestPoolLimit = 100

// rewardPrecomputeDB observes actual output writes and cursor commits while
// preserving the real backend's transaction and write path.
type rewardPrecomputeDB struct {
	ledgerdb.LedgerDB
	beforePoolOutputs func([]*models.RewardPoolOutput)
	onCursorCommit    func(epochengine.RewardPrecomputeCursor)
	// fullBatches is how many account output delete batches report a full
	// batch without deleting, as a SQL store does while more rows remain than
	// one transaction clears. The staged set the ledger role keeps clears a
	// round in one call, so this is the only way to reach the chunked reset
	// from a ledger test.
	fullBatches int
}

func (d *rewardPrecomputeDB) DeleteRewardAccountOutputBatchForEpoch(
	epoch uint64,
	limit int,
	txn ledgerdb.Txn,
) (int, error) {
	if d.fullBatches > 0 {
		d.fullBatches--
		return limit, nil
	}
	return d.LedgerDB.DeleteRewardAccountOutputBatchForEpoch(epoch, limit, txn)
}

func (d *rewardPrecomputeDB) SaveRewardPoolOutputs(
	outputs []*models.RewardPoolOutput,
	txn ledgerdb.Txn,
) error {
	if d.beforePoolOutputs != nil {
		d.beforePoolOutputs(outputs)
	}
	return d.LedgerDB.SaveRewardPoolOutputs(outputs, txn)
}

func (d *rewardPrecomputeDB) SetSyncState(
	key, value string,
	txn ledgerdb.Txn,
) error {
	if err := d.LedgerDB.SetSyncState(key, value, txn); err != nil {
		return err
	}
	if d.onCursorCommit == nil || !epochengine.IsRewardCursorKey(key) {
		return nil
	}
	var cursor epochengine.RewardPrecomputeCursor
	if err := json.Unmarshal([]byte(value), &cursor); err != nil {
		return err
	}
	txn.AfterCommit(func() { d.onCursorCommit(cursor) })
	return nil
}

// deleteRewardOutputsKeepingCursor models a stored cursor whose claimed
// outputs are missing. The normal output delete removes its cursor as well,
// so persist the identical cursor again in the same transaction.
func deleteRewardOutputsKeepingCursor(
	t *testing.T,
	ls *LedgerState,
	epoch uint64,
) {
	t.Helper()
	ldb := ls.ledgerDB()
	key := epochengine.RewardPrecomputeCursorKey(epoch)
	raw, err := ldb.GetSyncState(key, nil)
	require.NoError(t, err)
	require.NotEmpty(t, raw)
	txn := ldb.Begin(t.Context(), true)
	require.NoError(t, ldb.Run(txn, func(txn ledgerdb.Txn) error {
		if err := epochengine.DeleteUncreditedRewardOutputs(ldb, txn, epoch); err != nil {
			return err
		}
		return ldb.SetSyncState(key, raw, txn)
	}))
	actual, err := ldb.GetSyncState(key, nil)
	require.NoError(t, err)
	require.Equal(t, raw, actual)
	pools, err := ldb.GetRewardPoolOutputs(epoch, nil)
	require.NoError(t, err)
	require.Empty(t, pools)
}

// seedMultiPoolRewardPrecomputeFixture writes a reward round with poolCount
// pools, each with delegatorsPerPool ordinary member delegators plus its owner.
func seedMultiPoolRewardPrecomputeFixture(
	t testing.TB,
	poolCount, delegatorsPerPool int,
	protocolMajor uint,
) (*LedgerState, *database.Database) {
	t.Helper()
	maxSupply := uint64(100_010_000)
	if poolCount > rewardTestPoolLimit {
		maxSupply = 100_250_000
	}
	ls, db := newRewardCalculationTestLedgerWithSupply(t, maxSupply)
	seedMultiPoolRewardInputs(t, db, poolCount, delegatorsPerPool, protocolMajor)
	return ls, db
}

func TestDeferredStakeInputRecoveryPreservesRowsWhenReconstructionIsEmpty(
	t *testing.T,
) {
	t.Parallel()
	ls, db := seedMultiPoolRewardPrecomputeFixture(t, 1, 1, 7)
	const rewardSnapshotEpoch = uint64(1)
	partial := &models.RewardStakeInput{
		Epoch:         rewardSnapshotEpoch,
		PoolKeyHash:   chunkedFixtureCredential(0x40, 1),
		CredentialTag: 0,
		StakingKey:    chunkedFixtureCredential(0x60, 1),
		Stake:         123,
		Registered:    true,
		CapturedSlot:  100,
		BoundarySlot:  100,
	}
	require.NoError(t, seedDB(t, db).DeleteRewardInputsForEpoch(rewardSnapshotEpoch, nil))
	require.NoError(t, seedDB(t, db).SaveRewardStakeInputs([]*models.RewardStakeInput{partial}, nil))
	require.NoError(t, markRewardStakeInputsPending(
		ls.ledgerDB(), nil, rewardSnapshotEpoch, 100,
	))

	txn := db.Transaction(context.Background(), true)
	err := txn.Do(func(txn *database.Txn) error {
		return ls.engine().EnsureRewardStakeInputsReady(txn, rewardSnapshotEpoch)
	})
	require.ErrorIs(t, err, epochengine.ErrRewardStakeInputsUnrecoverable)
	require.ErrorContains(t, err, "returned no rows")

	inputs, err := seedDB(t, db).GetRewardStakeInputs(rewardSnapshotEpoch, nil)
	require.NoError(t, err)
	require.Len(t, inputs, 1, "empty reconstruction must not delete partial inputs")
	require.Equal(t, partial.Stake, inputs[0].Stake)
	pending, err := epochengine.LoadRewardStakeInputsPending(ls.ledgerDB(), nil)
	require.NoError(t, err)
	require.Len(t, pending.Entries, 1, "the snapshot must remain marked incomplete")
}

func TestApplyStakeRewardsHaltsWhenPendingInputsCannotBeReconstructed(
	t *testing.T,
) {
	t.Parallel()
	ls, db := seedMultiPoolRewardPrecomputeFixture(t, 1, 1, 7)
	const rewardSnapshotEpoch = uint64(1)
	require.NoError(t, seedDB(t, db).DeleteRewardInputsForEpoch(rewardSnapshotEpoch, nil))
	require.NoError(t, markRewardStakeInputsPending(
		ls.ledgerDB(), nil, rewardSnapshotEpoch, 100,
	))

	var fatalErr error
	ls.config.FatalErrorFunc = func(err error) {
		fatalErr = err
	}
	txn := db.Transaction(context.Background(), true)
	err := txn.Do(func(txn *database.Txn) error {
		return ls.engine().ApplyStakeRewards(
			context.Background(),
			txn, survivalNewEpoch, survivalBoundarySlot,
			false,
		)
	})
	require.ErrorIs(t, err, epochengine.ErrRequiredStakeRewardBasisUnavailable)
	require.ErrorIs(t, err, errHaltLedgerPipeline)
	require.ErrorIs(t, fatalErr, epochengine.ErrRequiredStakeRewardBasisUnavailable)
	require.ErrorIs(t, fatalErr, errHaltLedgerPipeline)

	pending, err := epochengine.LoadRewardStakeInputsPending(ls.ledgerDB(), nil)
	require.NoError(t, err)
	require.Len(t, pending.Entries, 1,
		"the unrecoverable snapshot must remain marked incomplete")
}

// A validation-only boundary rejects an unappliable reward round without
// stopping the node or counting a skipped round the chain never reached.
func TestApplyStakeRewardsValidationOnlyDoesNotStopNode(t *testing.T) {
	t.Parallel()
	for _, validationOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("validationOnly=%t", validationOnly), func(t *testing.T) {
			t.Parallel()
			ls, db := seedMultiPoolRewardPrecomputeFixture(t, 1, 1, 7)
			const rewardSnapshotEpoch = uint64(1)
			require.NoError(t, seedDB(t, db).DeleteRewardInputsForEpoch(rewardSnapshotEpoch, nil))
			require.NoError(t, markRewardStakeInputsPending(
				ls.ledgerDB(), nil, rewardSnapshotEpoch, 100,
			))
			ls.metrics.init(prometheus.NewRegistry())
			var fatalErr error
			ls.config.FatalErrorFunc = func(err error) { fatalErr = err }

			txn := db.Transaction(context.Background(), true)
			err := txn.Do(func(txn *database.Txn) error {
				return ls.engine().ApplyStakeRewards(
					context.Background(),
					txn, survivalNewEpoch, survivalBoundarySlot,
					validationOnly,
				)
			})
			require.ErrorIs(t, err, epochengine.ErrRequiredStakeRewardBasisUnavailable)
			require.ErrorIs(t, err, errHaltLedgerPipeline)
			skipped := testutil.ToFloat64(ls.metrics.skippedStakeRewardRounds)
			if validationOnly {
				require.NoError(t, fatalErr)
				require.Zero(t, skipped)
			} else {
				require.ErrorIs(t, fatalErr, epochengine.ErrRequiredStakeRewardBasisUnavailable)
				require.Equal(t, float64(1), skipped)
			}
		})
	}
}

// seedMultiPoolRewardInputs writes seedMultiPoolRewardPrecomputeFixture's
// reward round into db, on any metadata backend.
func seedMultiPoolRewardInputs(
	t testing.TB,
	db *database.Database,
	poolCount, delegatorsPerPool int,
	protocolMajor uint,
) {
	t.Helper()

	members := make([]int, poolCount)
	for i := range members {
		members[i] = delegatorsPerPool
	}
	seedMultiPoolRewardMemberCounts(t, db, members, protocolMajor)
}

func seedMultiPoolRewardMemberCounts(
	t testing.TB,
	db *database.Database,
	members []int,
	protocolMajor uint,
) {
	t.Helper()

	const (
		rewardSnapshotEpoch = uint64(1)
		performanceEpoch    = uint64(2)
		potsEpoch           = uint64(3)
		potsSlot            = uint64(200)
	)
	// Every pool mints one block before the pots epoch. Open the performance
	// epoch earlier for fixtures with enough pools to reach the chunk limit.
	require.LessOrEqual(t, len(members), int(potsSlot))
	firstMintedSlot := min(140, potsSlot-uint64(len(members)))
	performanceSlot := min(100, firstMintedSlot)

	pparams := &shelley.ShelleyProtocolParameters{
		NOpt:             10,
		A0:               rewardCalcRat(1, 2),
		Rho:              rewardCalcRat(1, 100),
		Tau:              rewardCalcRat(1, 10),
		Decentralization: rewardCalcRat(0, 1),
		ProtocolMajor:    protocolMajor,
		ProtocolMinor:    0,
	}
	pparamsCbor, err := cbor.Encode(pparams)
	require.NoError(t, err)

	require.NoError(t, seedDB(t, db).SetEpoch(
		performanceSlot, performanceEpoch, nil, nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, uint(potsSlot-performanceSlot), nil,
	))
	require.NoError(t, seedDB(t, db).SetEpoch(
		potsSlot, potsEpoch, nil, nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, 1_000, nil,
	))
	require.NoError(t, seedDB(t, db).SetPParams(
		pparamsCbor, performanceSlot, performanceEpoch, eras.ShelleyEraDesc.Id, nil,
	))
	require.NoError(t, seedDB(t, db).SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch:        potsEpoch,
		Reserves:     100_000_000,
		Fees:         1_000,
		CapturedSlot: potsSlot,
	}, nil))

	var poolInputs []*models.RewardPoolInput
	var stakeInputs []*models.RewardStakeInput
	var accounts []AccountChange
	var totalActiveStake uint64
	var memberIndex uint64

	for p, delegatorsPerPool := range members {
		poolKey := chunkedFixtureCredential(0x40, uint64(p)+1)
		rewardAccount := chunkedFixtureCredential(0x50, uint64(p)+1)
		var poolID lcommon.PoolKeyHash
		copy(poolID[:], poolKey)
		require.NoError(
			t,
			fxMintBlock(
				t, db,
				context.Background(),
				poolID,
				1,
				firstMintedSlot+uint64(p),
				nil,
			),
		)
		accounts = append(accounts, AccountChange{Account: models.Account{
			StakingKey: rewardAccount,
			Active:     true,
		}})

		ownerStake := uint64(500)
		delegatedStake := ownerStake
		stakeInputs = append(stakeInputs, &models.RewardStakeInput{
			Epoch:         rewardSnapshotEpoch,
			PoolKeyHash:   poolKey,
			CredentialTag: 0,
			StakingKey:    rewardAccount,
			Stake:         types.Uint64(ownerStake),
			Owner:         true,
			Registered:    true,
			CapturedSlot:  performanceSlot,
			BoundarySlot:  performanceSlot,
		})

		for d := range delegatorsPerPool {
			memberIndex++
			member := chunkedFixtureCredential(0x60, memberIndex)
			accounts = append(accounts, AccountChange{Account: models.Account{
				StakingKey: member,
				Active:     true,
			}})
			stake := uint64(100 + d*7)
			stakeInputs = append(stakeInputs, &models.RewardStakeInput{
				Epoch:         rewardSnapshotEpoch,
				PoolKeyHash:   poolKey,
				CredentialTag: 0,
				StakingKey:    member,
				Stake:         types.Uint64(stake),
				Registered:    true,
				CapturedSlot:  performanceSlot,
				BoundarySlot:  performanceSlot,
			})
			delegatedStake += stake
		}

		poolInputs = append(poolInputs, &models.RewardPoolInput{
			Epoch:                      rewardSnapshotEpoch,
			PoolKeyHash:                poolKey,
			RewardAccount:              rewardAccount,
			RewardAccountCredentialTag: 0,
			Margin: &types.Rat{
				Rat: big.NewRat(int64(p%10), 100),
			},
			Pledge:         types.Uint64(ownerStake),
			Cost:           types.Uint64(1),
			DelegatedStake: types.Uint64(delegatedStake),
			OwnerStake:     types.Uint64(ownerStake),
			DelegatorCount: uint64(delegatorsPerPool) + 1,
			CapturedSlot:   performanceSlot,
			BoundarySlot:   performanceSlot,
		})
		totalActiveStake += delegatedStake
	}
	// GetRewardPoolInputs returns rows ordered by pool_key_hash ascending;
	// keep the in-memory fixture in the same order so index-based assertions
	// (chunk boundaries, "pool N of the batch") read naturally.
	sort.Slice(poolInputs, func(i, j int) bool {
		return string(
			poolInputs[i].PoolKeyHash,
		) < string(
			poolInputs[j].PoolKeyHash,
		)
	})

	fxSeed(t, db, LedgerChanges{Accounts: accounts})
	require.NoError(t, seedDB(t, db).SaveRewardSnapshot(&models.RewardSnapshot{
		Epoch:            rewardSnapshotEpoch,
		SnapshotType:     "mark",
		TotalActiveStake: types.Uint64(totalActiveStake),
		TotalPoolCount:   uint64(len(poolInputs)),
		TotalDelegators:  uint64(len(stakeInputs)),
		CapturedSlot:     performanceSlot,
		BoundarySlot:     performanceSlot,
		ProtocolVersion:  protocolMajor,
	}, nil))
	require.NoError(t, seedDB(t, db).SaveRewardPoolInputs(poolInputs, nil))
	require.NoError(t, seedDB(t, db).SaveRewardStakeInputs(stakeInputs, nil))
}

// rewardPrecomputeOutputsSnapshot is the comparable, order-independent shape
// of a chunked or monolithic precompute's persisted result, used to prove the
// two are exactly equal regardless of chunk size.
type rewardPrecomputeOutputsSnapshot struct {
	pots           models.RewardAdaPots
	poolOutputs    map[string]models.RewardPoolOutput
	accountOutputs map[string]models.RewardAccountOutput
}

func snapshotRewardPrecomputeOutputs(
	t *testing.T,
	db *database.Database,
	rewardSnapshotEpoch, potsEpoch uint64,
) rewardPrecomputeOutputsSnapshot {
	t.Helper()

	pots, err := seedDB(t, db).GetRewardAdaPots(potsEpoch, nil)
	require.NoError(t, err)
	require.NotNil(t, pots)

	poolOutputs, err := seedDB(t, db).GetRewardPoolOutputs(rewardSnapshotEpoch, nil)
	require.NoError(t, err)
	poolByKey := make(map[string]models.RewardPoolOutput, len(poolOutputs))
	for _, output := range poolOutputs {
		cp := *output
		cp.ID = 0
		poolByKey[string(output.PoolKeyHash)] = cp
	}

	accountOutputs, err := seedDB(t, db).GetRewardAccountOutputs(
		rewardSnapshotEpoch,
		nil,
	)
	require.NoError(t, err)
	accountByKey := make(
		map[string]models.RewardAccountOutput,
		len(accountOutputs),
	)
	for _, output := range accountOutputs {
		cp := *output
		cp.ID = 0
		key := strconv.Itoa(int(output.CredentialTag)) + ":" +
			string(output.StakingKey) + ":" + string(output.PoolKeyHash) +
			":" + output.RewardType
		accountByKey[key] = cp
	}

	potsCopy := *pots
	potsCopy.ID = 0
	return rewardPrecomputeOutputsSnapshot{
		pots:           potsCopy,
		poolOutputs:    poolByKey,
		accountOutputs: accountByKey,
	}
}

// TestChunkedRewardPrecomputeUsesProductionBudgets reaches both chunk
// limits with real reward pool and stake inputs. Running the same chunks
// together in a boundary transaction must produce the same persisted result
// as committing each chunk separately in the background.
func TestChunkedRewardPrecomputeUsesProductionBudgets(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
		newEpoch            = rewardSnapshotEpoch + 3
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
	)
	members := make([]int, rewardTestPoolLimit+2)
	for i := range members {
		members[i] = 1
	}
	members[0] = 4_999 // The pool owner makes exactly 5,000 delegators.
	fixture := func() (*LedgerState, *database.Database, *epochengine.StakeRewardPrecomputeRound) {
		ls, db := newRewardCalculationTestLedgerWithSupply(t, 1_000_000_000)
		seedMultiPoolRewardMemberCounts(t, db, members, 7)
		round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
			newEpoch, capturedSlot, boundarySlot,
		)
		require.NoError(t, err)
		require.True(t, ok)
		return ls, db, round
	}
	ls, db, round := fixture()
	firstPool := round.PoolInputs[0].PoolKeyHash
	inputs, err := ls.ledgerDB().GetRewardStakeInputsInPoolKeyHashRange(
		rewardSnapshotEpoch, firstPool, firstPool, nil,
	)
	require.NoError(t, err)
	require.Len(t, inputs, 5_000)
	for _, completed := range []int{1, rewardTestPoolLimit + 1, len(members)} {
		done, err := ls.stakeRewardPrecomputeChunkStep(round)
		require.NoError(t, err)
		require.Equal(t, completed == len(members), done)
		cursor, err := epochengine.LoadRewardPrecomputeCursor(
			ls.ledgerDB(), nil, rewardSnapshotEpoch,
		)
		require.NoError(t, err)
		require.NotNil(t, cursor)
		require.Equal(t, completed, cursor.CompletedPools)
		require.Equal(t, done, cursor.Done)
		pools, err := ls.ledgerDB().GetRewardPoolOutputs(rewardSnapshotEpoch, nil)
		require.NoError(t, err)
		require.Len(t, pools, completed)
	}

	inline, inlineDB, inlineRound := fixture()
	txn := inline.ledgerDB().Begin(t.Context(), true)
	require.NoError(t, inline.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
		done, err := inline.engine().StakeRewardPrecomputeChunksInTxn(
			t.Context(), txn, inlineRound, 0,
		)
		require.NoError(t, err)
		require.True(t, done)
		return nil
	}))
	require.Equal(t,
		snapshotRewardPrecomputeOutputs(t, inlineDB, rewardSnapshotEpoch, potsEpoch),
		snapshotRewardPrecomputeOutputs(t, db, rewardSnapshotEpoch, potsEpoch),
	)
}

// TestChunkedRewardPrecomputeMatchesMonolithicCalculation proves the
// chunked precompute reproduces exactly what the pre-existing, still-current
// monolithic path (CalculateStakeRewardApplication +
// ApplyStakeRewardApplication, what ApplyStakeRewards falls back to inline at
// the boundary) persists for the same reward round: every pool output, every
// account output, and the credited account_reward_delta/network_state
// mutations. The rewards-package test proves the arithmetic is equivalent in
// isolation; this proves the ledger-level orchestration around it (which
// pool-input/stake-input rows feed which rewards.Pool, which accounts count
// as active/prefiltered) wires the chunked path to the same real inputs.
func TestChunkedRewardPrecomputeMatchesMonolithicCalculation(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
		newEpoch            = rewardSnapshotEpoch + 3
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
	)
	poolCount, delegatorsPerPool := rewardTestPoolLimit+1, 2

	monolithic, monolithicDB := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	writeTxn := monolithicDB.Transaction(context.Background(), true)
	require.NoError(t, writeTxn.Do(func(txn *database.Txn) error {
		app, ok, err := monolithic.engine().CalculateStakeRewardApplication(
			context.Background(),
			txn, newEpoch, capturedSlot, boundarySlot, true,
		)
		require.NoError(t, err)
		require.True(t, ok, "fixture must produce a calculable reward round")
		return monolithic.engine().ApplyStakeRewardApplication(context.Background(), txn, app, boundarySlot)
	}))
	monolithicResult := snapshotRewardPrecomputeOutputs(
		t, monolithicDB, rewardSnapshotEpoch, potsEpoch,
	)

	chunked, chunkedDB := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	require.NoError(t, chunked.runChunkedStakeRewardPrecompute(
		newEpoch, capturedSlot, boundarySlot,
	))
	chunkedResult := snapshotRewardPrecomputeOutputs(
		t, chunkedDB, rewardSnapshotEpoch, potsEpoch,
	)

	require.Len(t, monolithicResult.poolOutputs, poolCount)
	require.Equal(t, monolithicResult, chunkedResult)
}

// TestChunkedRewardPrecomputeResumesAfterInterruption proves the resumable
// half of the design: a run stopped partway through (simulating a process
// restart between chunks) picks back up from the persisted cursor on its
// next invocation rather than recomputing already-committed pools, and the
// final result is identical to an uninterrupted run.
func TestChunkedRewardPrecomputeResumesAfterInterruption(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
		eventBoundarySlot   = uint64(200)
	)
	poolCount, delegatorsPerPool := rewardTestPoolLimit+1, 2

	ls, db := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)

	// Drive exactly one chunk step directly and stop, rather than running
	// the full loop: a process crash always lands between two committed
	// transactions, never mid-transaction (the transaction itself is atomic),
	// so calling stakeRewardPrecomputeChunkStep once and abandoning the round
	// is the faithful simulation, not an injected panic.
	round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		rewardSnapshotEpoch+3, eventBoundarySlot, 1_200,
	)
	require.NoError(t, err)
	require.True(t, ok)
	done, err := ls.stakeRewardPrecomputeChunkStep(round)
	require.NoError(t, err)
	require.False(t, done, "fixture must need more than one chunk to complete")

	partialPoolOutputs, err := seedDB(t, db).GetRewardPoolOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	require.Len(
		t,
		partialPoolOutputs,
		rewardTestPoolLimit,
		"only the first chunk should have committed",
	)

	pots, err := seedDB(t, db).GetRewardAdaPots(potsEpoch, nil)
	require.NoError(t, err)
	require.Equal(
		t, types.Uint64(0), pots.Rewards,
		"the round is not complete, so its pots.Rewards marker must not be set",
	)

	// Resume: a fresh call (as a restarted process's first attempt would
	// make) must continue from the cursor rather than recomputing the first chunk.
	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		rewardSnapshotEpoch+3, eventBoundarySlot, 1_200,
	))

	resumed := snapshotRewardPrecomputeOutputs(
		t, db, rewardSnapshotEpoch, potsEpoch,
	)
	require.Len(t, resumed.poolOutputs, poolCount)
	require.Len(
		t, resumed.accountOutputs, poolCount*(delegatorsPerPool+1),
	)

	// An uninterrupted run over a fresh, identically-seeded database must
	// reach the same result.
	uninterrupted, uninterruptedDB := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	require.NoError(t, uninterrupted.runChunkedStakeRewardPrecompute(
		rewardSnapshotEpoch+3, eventBoundarySlot, 1_200,
	))
	reference := snapshotRewardPrecomputeOutputs(
		t, uninterruptedDB, rewardSnapshotEpoch, potsEpoch,
	)
	require.Equal(t, reference, resumed)
}

// TestChunkedRewardPrecomputeAdoptsCursorCapturedSlot pins that every
// derived row of an epoch carries one captured slot: a round interrupted at
// one captured slot and resumed at another (the startup path captures at the
// current tip) adopts the cursor's slot and keeps its committed chunk rather
// than stamp the remaining pools with the later slot.
func TestChunkedRewardPrecomputeAdoptsCursorCapturedSlot(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		newEpoch            = rewardSnapshotEpoch + 3
		boundarySlot        = uint64(1_200)
		firstSlot           = uint64(200)
		laterSlot           = uint64(300)
	)
	poolCount, delegatorsPerPool := rewardTestPoolLimit+1, 2

	ls, db := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)

	round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, firstSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	done, err := ls.stakeRewardPrecomputeChunkStep(round)
	require.NoError(t, err)
	require.False(t, done)

	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		newEpoch, laterSlot, boundarySlot,
	))

	poolOutputs, err := seedDB(t, db).GetRewardPoolOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	require.Len(t, poolOutputs, poolCount)
	accountOutputs, err := seedDB(t, db).GetRewardAccountOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	require.Len(t, accountOutputs, poolCount*(delegatorsPerPool+1))
	slots := map[uint64]int{}
	for _, o := range poolOutputs {
		slots[o.CapturedSlot]++
	}
	for _, o := range accountOutputs {
		slots[o.CapturedSlot]++
	}
	require.Equal(
		t, map[uint64]int{firstSlot: poolCount + len(accountOutputs)},
		slots,
		"every row of the epoch must share the interrupted round's captured slot",
	)
}

// TestChunkedRewardPrecomputeRestartKeepsRoundSlot pins that a cursor whose
// committed rows are gone is not adopted: Pass 2 starts over, so the restarted
// rows carry the resuming round's own captured slot, not the stale cursor's.
func TestChunkedRewardPrecomputeRestartKeepsRoundSlot(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		newEpoch            = rewardSnapshotEpoch + 3
		boundarySlot        = uint64(1_200)
		firstSlot           = uint64(200)
		laterSlot           = uint64(300)
	)
	poolCount, delegatorsPerPool := rewardTestPoolLimit+1, 2

	ls, db := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)

	round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, firstSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	done, err := ls.stakeRewardPrecomputeChunkStep(round)
	require.NoError(t, err)
	require.False(t, done)
	deleteRewardOutputsKeepingCursor(t, ls, rewardSnapshotEpoch)

	resumed, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, laterSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	cursor, startIndex, err := ls.engine().ResumableRewardPrecomputeCursor(
		seedDB(t, db), nil, resumed,
	)
	require.NoError(t, err)
	require.Nil(t, cursor, "a cursor without its rows must not be resumed")
	require.Zero(t, startIndex)
	require.Equal(t, laterSlot, resumed.CapturedSlot,
		"a discarded cursor must not replace the round's captured slot")
}

// TestEpochBoundaryReusesBackgroundChunkAtOneSlot pins that the boundary
// finishes an unfinished background round from its cursor, keeping the
// committed chunk and its captured slot, instead of redoing Pass 2.
func TestEpochBoundaryReusesBackgroundChunkAtOneSlot(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		newEpoch            = rewardSnapshotEpoch + 3
		boundarySlot        = uint64(1_200)
		backgroundSlot      = uint64(200)
	)
	poolCount, delegatorsPerPool := rewardTestPoolLimit+1, 2

	ls, db := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)

	round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, backgroundSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	done, err := ls.stakeRewardPrecomputeChunkStep(round)
	require.NoError(t, err)
	require.False(t, done)

	boundaryTxn := ls.ledgerDB().Begin(context.Background(), true)
	require.NoError(t, ls.ledgerDB().Run(boundaryTxn, func(txn ledgerdb.Txn) error {
		_, _, err := ls.engine().BoundaryStakeRewardApplication(
			ls.lifecycleContext(), txn, newEpoch, boundarySlot,
		)
		return err
	}))

	poolOutputs, err := seedDB(t, db).GetRewardPoolOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	require.Len(t, poolOutputs, poolCount)
	accountOutputs, err := seedDB(t, db).GetRewardAccountOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	slots := map[uint64]int{}
	for _, o := range poolOutputs {
		slots[o.CapturedSlot]++
	}
	for _, o := range accountOutputs {
		slots[o.CapturedSlot]++
	}
	require.Equal(
		t, map[uint64]int{backgroundSlot: poolCount + len(accountOutputs)},
		slots,
		"the boundary must finish the background round at its captured slot",
	)
}

func TestChunkedRewardPrecomputeRestartsOnInputFingerprintChange(t *testing.T) {
	t.Parallel()
	const (
		rewardSnapshotEpoch = uint64(1)
		newEpoch            = rewardSnapshotEpoch + 3
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
		poolCount           = rewardTestPoolLimit + 1
		delegatorsPerPool   = 2
	)
	mutateInput := func(t *testing.T, db *database.Database) {
		t.Helper()
		inputs, err := seedDB(t, db).GetRewardPoolInputs(rewardSnapshotEpoch, nil)
		require.NoError(t, err)
		require.NotEmpty(t, inputs)
		inputs[0].Margin = &types.Rat{Rat: big.NewRat(1, 5)}
		require.NoError(t, seedDB(t, db).SaveRewardPoolInputs(inputs, nil))
	}
	buildChangedPartial := func(
		t *testing.T,
		ls *LedgerState,
		db *database.Database,
	) rewardPrecomputeOutputsSnapshot {
		t.Helper()
		round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
			newEpoch, capturedSlot, boundarySlot,
		)
		require.NoError(t, err)
		require.True(t, ok)
		done, err := ls.stakeRewardPrecomputeChunkStep(round)
		require.NoError(t, err)
		require.False(t, done)
		return snapshotRewardPrecomputeOutputs(
			t, db, rewardSnapshotEpoch, 3,
		)
	}

	resumed, resumedDB := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	oldRound, ok, err := resumed.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, capturedSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	done, err := resumed.stakeRewardPrecomputeChunkStep(oldRound)
	require.NoError(t, err)
	require.False(t, done)
	oldCursor, err := epochengine.LoadRewardPrecomputeCursor(
		seedDB(t, resumedDB), nil, rewardSnapshotEpoch,
	)
	require.NoError(t, err)
	require.NotNil(t, oldCursor)
	mutateInput(t, resumedDB)
	newRound, ok, err := resumed.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, capturedSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEqual(t, oldCursor.InputFingerprint, newRound.InputFingerprint)
	got := buildChangedPartial(t, resumed, resumedDB)
	require.Len(t, got.poolOutputs, rewardTestPoolLimit, "changed inputs must discard old chunk progress")

	reference, referenceDB := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	mutateInput(t, referenceDB)
	want := buildChangedPartial(t, reference, referenceDB)
	require.Equal(t, want, got)
}

func TestChunkedRewardPrecomputeRestartsOnInactivityWindowChange(t *testing.T) {
	t.Parallel()
	const (
		rewardSnapshotEpoch = uint64(1)
		newEpoch            = rewardSnapshotEpoch + 3
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
		poolCount           = rewardTestPoolLimit + 1
		delegatorsPerPool   = 2
	)
	ls, db := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	ls.config.DelegatorInactivityEnabled = true
	ls.config.DelegatorInactivity = 5

	oldRound, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, capturedSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	for {
		done, stepErr := ls.stakeRewardPrecomputeChunkStep(oldRound)
		require.NoError(t, stepErr)
		if done {
			break
		}
	}
	oldCursor, err := epochengine.LoadRewardPrecomputeCursor(
		ls.ledgerDB(), nil, rewardSnapshotEpoch,
	)
	require.NoError(t, err)
	require.NotNil(t, oldCursor)
	require.True(t, oldCursor.Done)

	// A restart may retain this database and cursor while changing the CIP-0163
	// inactivity window.
	ls.config.DelegatorInactivity = 6
	newRound, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, capturedSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEqual(t, oldCursor.InputFingerprint, newRound.InputFingerprint)
	cursor, startIndex, err := ls.engine().ResumableRewardPrecomputeCursor(
		ls.ledgerDB(), nil, newRound,
	)
	require.NoError(t, err)
	require.Nil(t, cursor, "changed guard settings must invalidate the completed cursor")
	require.Zero(t, startIndex)

	done, err := ls.stakeRewardPrecomputeChunkStep(newRound)
	require.NoError(t, err)
	require.False(t, done, "changed guard settings must restart Pass 2")
	poolOutputs, err := seedDB(t, db).GetRewardPoolOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	require.Len(t, poolOutputs, rewardTestPoolLimit, "restarting must discard the prior completed outputs")
}

// TestChunkedRewardPrecomputeRestartsOnGenerationChange proves the other
// half of "repairable": a rollback that bumps rewardInputGeneration between
// two chunks must not let the next chunk keep extending the abandoned run,
// and a fresh attempt must finish using a newly resolved round.
func TestChunkedRewardPrecomputeRestartsOnGenerationChange(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
		eventBoundarySlot   = uint64(200)
	)
	poolCount, delegatorsPerPool := rewardTestPoolLimit+1, 2

	ls, db := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)

	ldb := ls.ledgerDB()
	ls.ldb = &rewardPrecomputeDB{
		LedgerDB: ldb,
		onCursorCommit: func(cursor epochengine.RewardPrecomputeCursor) {
			if !cursor.Done && cursor.CompletedPools == rewardTestPoolLimit {
				ls.rewardInputGeneration.Add(1)
			}
		},
	}

	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		rewardSnapshotEpoch+3, eventBoundarySlot, 1_200,
	))

	// The bump happened after the first chunk committed and the run then
	// observed it at the top of the second chunk step, so it stopped with
	// exactly the first chunk's rows on disk and no completion marker.
	partial, err := seedDB(t, db).GetRewardPoolOutputs(rewardSnapshotEpoch, nil)
	require.NoError(t, err)
	require.Len(t, partial, rewardTestPoolLimit)
	pots, err := seedDB(t, db).GetRewardAdaPots(potsEpoch, nil)
	require.NoError(t, err)
	require.Equal(t, types.Uint64(0), pots.Rewards)

	// A fresh attempt resolves the reward inputs under the new generation
	// and completes the round.
	ls.ldb = ldb
	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		rewardSnapshotEpoch+3, eventBoundarySlot, 1_200,
	))
	final := snapshotRewardPrecomputeOutputs(
		t, db, rewardSnapshotEpoch, potsEpoch,
	)
	require.Len(t, final.poolOutputs, poolCount)
	require.Len(t, final.accountOutputs, poolCount*(delegatorsPerPool+1))
}

// TestChunkedRewardPrecomputeFinishesDegenerateRound pins a round with pools
// but nothing to split (no reserves and no fees): Pass 1 returns no per-pool
// results, so the chunked precompute must finish the round without running
// the member split, and the boundary must move the same pots as the
// monolithic calculation.
func TestChunkedRewardPrecomputeFinishesDegenerateRound(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
		newEpoch            = rewardSnapshotEpoch + 3
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
	)
	degenerate := func(t *testing.T) (*LedgerState, *database.Database) {
		ls, db := seedMultiPoolRewardPrecomputeFixture(t, 4, 2, 7)
		require.NoError(t, seedDB(t, db).SaveRewardAdaPots(
			&models.RewardAdaPots{
				Epoch:        potsEpoch,
				Treasury:     5_000,
				CapturedSlot: capturedSlot,
			}, nil,
		))
		return ls, db
	}

	monolithic, monolithicDB := degenerate(t)
	writeTxn := monolithicDB.Transaction(context.Background(), true)
	require.NoError(t, writeTxn.Do(func(txn *database.Txn) error {
		app, ok, err := monolithic.engine().CalculateStakeRewardApplication(
			context.Background(),
			txn, newEpoch, capturedSlot, boundarySlot, true,
		)
		require.NoError(t, err)
		require.True(t, ok)
		return monolithic.engine().ApplyStakeRewardApplication(context.Background(), txn, app, boundarySlot)
	}))
	want := snapshotRewardPrecomputeOutputs(
		t, monolithicDB, rewardSnapshotEpoch, potsEpoch,
	)
	wantState, err := seedDB(t, monolithicDB).GetNetworkState(nil)
	require.NoError(t, err)
	require.NotNil(t, wantState)

	chunked, chunkedDB := degenerate(t)
	require.NoError(t, chunked.runChunkedStakeRewardPrecompute(
		newEpoch, capturedSlot, boundarySlot,
	))
	cursor, err := epochengine.LoadRewardPrecomputeCursor(
		seedDB(t, chunkedDB), nil, rewardSnapshotEpoch,
	)
	require.NoError(t, err)
	require.NotNil(t, cursor)
	require.True(t, cursor.Done, "a degenerate round finishes in one step")
	writeTxn = chunkedDB.Transaction(context.Background(), true)
	require.NoError(t, writeTxn.Do(func(txn *database.Txn) error {
		return chunked.engine().ApplyStakeRewards(context.Background(), txn, newEpoch, boundarySlot, false)
	}))
	settleRewardCredits(t, chunked)
	require.Equal(t, want, snapshotRewardPrecomputeOutputs(
		t, chunkedDB, rewardSnapshotEpoch, potsEpoch,
	))
	gotState, err := seedDB(t, chunkedDB).GetNetworkState(nil)
	require.NoError(t, err)
	require.NotNil(t, gotState)
	require.Equal(t, wantState.Reserves, gotState.Reserves)
	require.Equal(t, wantState.Treasury, gotState.Treasury)
}

// A chunk transaction holds the only write connection, so its size is bounded
// by delegators as well as pools: a run of large pools must not make one chunk
// that stalls block application for tens of seconds.
func TestRewardPrecomputeChunkEndBoundsDelegators(t *testing.T) {
	pools := func(counts ...uint64) []*models.RewardPoolInput {
		ret := make([]*models.RewardPoolInput, len(counts))
		for i, count := range counts {
			ret[i] = &models.RewardPoolInput{DelegatorCount: count}
		}
		return ret
	}
	tests := []struct {
		name       string
		pools      []*models.RewardPoolInput
		start      int
		maxPools   int
		maxMembers uint64
		want       int
	}{
		{"budget reached", pools(3000, 3000, 3000, 10), 0, 100, 5000, 2},
		{"one oversized pool", pools(20000, 10, 10), 0, 100, 5000, 1},
		{"pool cap first", pools(1, 1, 1, 1, 1), 0, 3, 5000, 3},
		{"tail", pools(10, 10, 6000, 10), 3, 100, 5000, 4},
		{"no counts", pools(0, 0, 0), 0, 2, 5000, 2},
		{"from offset", pools(10, 4000, 4000, 4000), 1, 100, 5000, 3},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := epochengine.RewardPrecomputeChunkEnd(
				test.pools, test.start, test.maxPools, test.maxMembers,
			)
			if got != test.want {
				t.Fatalf("chunk end = %d, want %d", got, test.want)
			}
		})
	}
}

// TestChunkedRewardPrecomputeLeavesCreditedRoundOutputs reproduces a retry
// precompute resolved before its boundary committed whose first chunk runs
// after the boundary credited the round. Its fence and snapshot still match,
// and its inputs differ from the completed cursor's, so without the credited
// check it would clear the credited outputs and rewrite one chunk.
func TestChunkedRewardPrecomputeLeavesCreditedRoundOutputs(t *testing.T) {
	t.Parallel()
	const (
		rewardSnapshotEpoch = uint64(1)
		newEpoch            = rewardSnapshotEpoch + 3
		potsEpoch           = uint64(3)
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
		poolCount           = 6
		delegatorsPerPool   = 3
	)
	ls, db := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		newEpoch, capturedSlot, boundarySlot,
	))
	credited := snapshotRewardPrecomputeOutputs(
		t, db, rewardSnapshotEpoch, potsEpoch,
	)
	require.Len(t, credited.poolOutputs, poolCount)

	inputs, err := seedDB(t, db).GetRewardPoolInputs(rewardSnapshotEpoch, nil)
	require.NoError(t, err)
	require.NotEmpty(t, inputs)
	inputs[0].Margin = &types.Rat{Rat: big.NewRat(1, 5)}
	require.NoError(t, seedDB(t, db).SaveRewardPoolInputs(inputs, nil))
	retry, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, capturedSlot+500, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)

	require.NoError(t, seedDB(t, db).AddAppliedRewardCreditRound(
		models.RewardCreditRound{
			SnapshotEpoch: rewardSnapshotEpoch,
			BoundarySlot:  boundarySlot,
		}, nil,
	))

	done, err := ls.stakeRewardPrecomputeChunkStep(retry)
	require.NoError(t, err)
	after := snapshotRewardPrecomputeOutputs(
		t, db, rewardSnapshotEpoch, potsEpoch,
	)
	require.Len(t, after.poolOutputs, poolCount,
		"a credited round's pool outputs must survive a late retry chunk")
	require.Equal(t, credited, after)
	require.True(t, done, "a credited round must stop the retry")

	txn := db.Transaction(context.Background(), true)
	err = txn.Do(func(txn *database.Txn) error {
		_, err := ls.engine().StakeRewardPrecomputeChunksInTxn(
			context.Background(), txn, retry, 1,
		)
		return err
	})
	require.ErrorContains(t, err, "credited round")
	require.Equal(
		t,
		credited,
		snapshotRewardPrecomputeOutputs(t, db, rewardSnapshotEpoch, potsEpoch),
	)
}

// A round whose previous attempt left more account outputs than one
// transaction clears spends several background steps on the clearing, and
// each step commits its own transaction. Until the last, the old outputs and
// the resetting cursor are all the round has written; afterwards the round
// computes exactly what an uninterrupted run does, with none of the old rows.
func TestChunkedRewardPrecomputeClearsOldOutputsAcrossSteps(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
		newEpoch            = rewardSnapshotEpoch + 3
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
		clearingSteps       = 2
	)
	poolCount, delegatorsPerPool := rewardTestPoolLimit+1, 2

	ls, db := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	old := &models.RewardAccountOutput{
		StakingKey:   chunkedFixtureCredential(0x70, 1),
		PoolKeyHash:  chunkedFixtureCredential(0x40, 1),
		RewardType:   "member",
		Epoch:        rewardSnapshotEpoch,
		Amount:       1,
		Spendable:    true,
		CapturedSlot: capturedSlot,
		BoundarySlot: boundarySlot,
	}
	require.NoError(t, seedDB(t, db).SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{old}, nil,
	))
	ls.ldb = &rewardPrecomputeDB{
		LedgerDB:    ls.ledgerDB(),
		fullBatches: clearingSteps,
	}

	round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		newEpoch, capturedSlot, boundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	for step := 1; step <= clearingSteps; step++ {
		done, err := ls.stakeRewardPrecomputeChunkStep(round)
		require.NoError(t, err)
		require.False(t, done)
		cursor, err := epochengine.LoadRewardPrecomputeCursor(
			ls.ledgerDB(), nil, rewardSnapshotEpoch,
		)
		require.NoError(t, err)
		require.NotNil(t, cursor, "step %d saved no cursor", step)
		require.True(t, cursor.Resetting, "step %d", step)
		accounts, err := seedDB(t, db).GetRewardAccountOutputs(
			rewardSnapshotEpoch, nil,
		)
		require.NoError(t, err)
		require.Len(t, accounts, 1, "step %d cleared early", step)
		pools, err := seedDB(t, db).GetRewardPoolOutputs(
			rewardSnapshotEpoch, nil,
		)
		require.NoError(t, err)
		require.Empty(t, pools, "step %d computed before the clearing ended", step)
	}

	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		newEpoch, capturedSlot, boundarySlot,
	))
	got := snapshotRewardPrecomputeOutputs(
		t, db, rewardSnapshotEpoch, potsEpoch,
	)

	fresh, freshDB := seedMultiPoolRewardPrecomputeFixture(
		t, poolCount, delegatorsPerPool, 7,
	)
	require.NoError(t, fresh.runChunkedStakeRewardPrecompute(
		newEpoch, capturedSlot, boundarySlot,
	))
	require.Equal(t, snapshotRewardPrecomputeOutputs(
		t, freshDB, rewardSnapshotEpoch, potsEpoch,
	), got)
	require.Len(t, got.poolOutputs, poolCount)
}

// A batch limit that is not positive must not turn into a full wipe of the
// epoch's staged outputs.
func TestStagedRewardOutputBatchDeleteRejectsANonPositiveLimit(t *testing.T) {
	t.Parallel()
	_, db := seedMultiPoolRewardPrecomputeFixture(t, 1, 1, 7)
	ldb := seedDB(t, db)
	require.NoError(t, ldb.SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{{
			StakingKey:  chunkedFixtureCredential(0x70, 1),
			PoolKeyHash: chunkedFixtureCredential(0x40, 1),
			RewardType:  "member", Epoch: 1, Amount: 1, Spendable: true,
		}}, nil,
	))
	for _, limit := range []int{0, -1} {
		_, err := ldb.DeleteRewardAccountOutputBatchForEpoch(1, limit, nil)
		require.Error(t, err)
	}
	kept, err := ldb.GetRewardAccountOutputs(1, nil)
	require.NoError(t, err)
	require.Len(t, kept, 1)
}
