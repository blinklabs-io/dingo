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

package snapshot

import (
	"bytes"
	"context"
	"database/sql"
	"math"
	"math/big"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// setupTestDB creates a database.Database backed by temporary Badger and
// SQLite stores. Cleanup is registered with the test.
func setupTestDB(t testing.TB) *database.Database {
	t.Helper()
	tmpDir := t.TempDir()

	db, err := dbtest.NewReleasedDatabase(t, &database.Config{
		DataDir: tmpDir,
	})
	require.NoError(t, err, "create database")

	return db
}

func calculateHistoricalStakeForTest(
	t *testing.T,
	calc *Calculator,
	slot uint64,
) (*StakeDistribution, error) {
	t.Helper()
	ctx := t.Context()
	txn := calc.db.Begin(ctx, false)
	defer func() { require.NoError(t, txn.Commit()) }()
	return calc.CalculateStakeDistributionInTxn(ctx, txn, slot)
}

func snapshotSQLDB(t *testing.T, db *database.Database) *sql.DB {
	t.Helper()
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)
	return raw
}

// seedPoolAndDelegations creates a pool, accounts, and UTxOs for testing
// stake distribution calculations.
func seedPoolAndDelegations(
	t *testing.T,
	db *database.Database,
	poolKeyHash []byte,
	delegations []struct {
		stakingKey  []byte
		utxoAmounts []types.Uint64
	},
	slot uint64,
) {
	t.Helper()
	seedPoolAndDelegationsWithRewardAccount(
		t,
		db,
		poolKeyHash,
		nil,
		delegations,
		slot,
	)
}

func seedPoolAndDelegationsWithRewardAccount(
	t *testing.T,
	db *database.Database,
	poolKeyHash []byte,
	rewardAccount []byte,
	delegations []struct {
		stakingKey  []byte
		utxoAmounts []types.Uint64
	},
	slot uint64,
) {
	t.Helper()
	var poolRewardAccount []byte
	regRewardAccount := make([]byte, 28)
	if rewardAccount != nil {
		poolRewardAccount = append([]byte(nil), rewardAccount...)
		regRewardAccount = append([]byte(nil), rewardAccount...)
	}
	pool := &models.Pool{
		PoolKeyHash:   poolKeyHash,
		VrfKeyHash:    make([]byte, 32),
		Pledge:        1000000,
		Cost:          340000000,
		Margin:        &types.Rat{Rat: big.NewRat(1, 100)},
		RewardAccount: poolRewardAccount,
	}
	reg := &models.PoolRegistration{
		PoolKeyHash: poolKeyHash,
		AddedSlot:   slot,
		Pledge:      1000000,
		Cost:        340000000,
		Margin: &types.Rat{
			Rat: big.NewRat(1, 100),
		},
		VrfKeyHash:    make([]byte, 32),
		RewardAccount: regRewardAccount,
	}
	require.NoError(
		t,
		db.ImportPool(context.Background(), nil, pool, reg),
		"import pool",
	)
	seedDelegatedOutputs(t, db, poolKeyHash, delegations, slot)
}

func seedDelegatedOutputs(
	t *testing.T,
	db *database.Database,
	poolKeyHash []byte,
	delegations []struct {
		stakingKey  []byte
		utxoAmounts []types.Uint64
	},
	slot uint64,
) {
	t.Helper()
	for i, d := range delegations {
		account := models.Account{
			StakingKey: d.stakingKey,
			Pool:       poolKeyHash,
			AddedSlot:  slot,
			Active:     true,
		}
		require.NoError(
			t,
			db.CreateAccount(context.Background(), nil, &account),
			"create account %d",
			i,
		)

		for j, amount := range d.utxoAmounts {
			txId := make([]byte, 32)
			copy(txId, poolKeyHash[:min(len(poolKeyHash), 28)])
			txId[28] = byte(i)
			txId[29] = byte(j)
			txId[30] = byte(i ^ j)
			txId[31] = byte(i + j + 1)

			utxo := models.Utxo{
				TxId:       txId,
				OutputIdx:  uint32(j),
				StakingKey: d.stakingKey,
				Amount:     amount,
				AddedSlot:  slot,
			}
			require.NoError(
				t,
				db.CreateUtxo(context.Background(), nil, &utxo),
				"create utxo",
			)
		}
	}
}

func seedSnapshotEpoch(t *testing.T, db *database.Database) {
	t.Helper()
	seedEpochs(t, db, []models.Epoch{
		{
			EpochId:       10,
			StartSlot:     0,
			LengthInSlots: 432000,
		},
	})
}

func seedEpochs(t *testing.T, db *database.Database, epochs []models.Epoch) {
	t.Helper()
	for _, epoch := range epochs {
		slotLength := epoch.SlotLength
		if slotLength == 0 {
			slotLength = 1
		}
		require.NoError(t, db.SetEpoch(
			epoch.StartSlot,
			epoch.EpochId,
			epoch.Nonce,
			epoch.EvolvingNonce,
			epoch.CandidateNonce,
			epoch.LastEpochBlockNonce,
			eras.ShelleyEraDesc.Id,
			slotLength,
			epoch.LengthInSlots,
			nil,
		), "create epoch %d", epoch.EpochId)
	}
}

// seedCertificate creates a Transaction and Certificate row directly (bypassing
// the normal block-application path) and returns the certificate's ID, for
// tests that need to seed certificate-history-driven stake
// delegation/registration/deregistration rows at a specific slot/ordering.
func seedCertificate(
	t *testing.T,
	raw *sql.DB,
	slot uint64,
	blockIndex uint32,
	certIndex uint,
	certType lcommon.CertificateType,
) uint {
	t.Helper()
	txHash := make([]byte, 32)
	txHash[0] = byte(slot)
	txHash[1] = byte(slot >> 8)
	txHash[2] = byte(blockIndex)
	txHash[3] = byte(certIndex)
	txHash[4] = byte(certType)
	result, err := testutil.ExecTransactionInsert(raw,
		`
INSERT INTO "transaction" (hash, slot, block_index)
VALUES (?, ?, ?)`,
		txHash, slot, blockIndex,
	)
	require.NoError(t, err, "create tx for cert")
	txID, err := result.LastInsertId()
	require.NoError(t, err)
	result, err = raw.Exec(`
INSERT INTO certs (transaction_id, slot, cert_index, cert_type)
VALUES (?, ?, ?, ?)`,
		txID, slot, certIndex, uint(certType),
	)
	require.NoError(t, err, "create cert")
	certID, err := result.LastInsertId()
	require.NoError(t, err)
	return uint(certID)
}

func seedStakeRegistration(
	t *testing.T,
	raw *sql.DB,
	registration models.StakeRegistration,
) {
	t.Helper()
	_, err := raw.Exec(`
INSERT INTO stake_registration (
    staking_key, credential_tag, certificate_id, added_slot, deposit_amount
) VALUES (?, ?, ?, ?, ?)`,
		registration.StakingKey,
		registration.CredentialTag,
		registration.CertificateID,
		registration.AddedSlot,
		strconv.FormatUint(uint64(registration.DepositAmount), 10),
	)
	require.NoError(t, err)
}

func seedStakeDelegation(
	t *testing.T,
	raw *sql.DB,
	delegation models.StakeDelegation,
) {
	t.Helper()
	_, err := raw.Exec(`
INSERT INTO stake_delegation (
    staking_key, credential_tag, pool_key_hash, certificate_id, added_slot
) VALUES (?, ?, ?, ?, ?)`,
		delegation.StakingKey,
		delegation.CredentialTag,
		delegation.PoolKeyHash,
		delegation.CertificateID,
		delegation.AddedSlot,
	)
	require.NoError(t, err)
}

func seedStakeDeregistration(
	t *testing.T,
	raw *sql.DB,
	deregistration models.StakeDeregistration,
) {
	t.Helper()
	_, err := raw.Exec(`
INSERT INTO stake_deregistration (
    staking_key, credential_tag, certificate_id, added_slot
) VALUES (?, ?, ?, ?)`,
		deregistration.StakingKey,
		deregistration.CredentialTag,
		deregistration.CertificateID,
		deregistration.AddedSlot,
	)
	require.NoError(t, err)
}

func seedRewardLiveStake(
	t *testing.T,
	raw *sql.DB,
	rows []models.RewardLiveStake,
) {
	t.Helper()
	for i := range rows {
		row := &rows[i]
		_, err := raw.Exec(`
INSERT INTO reward_live_stake (
    pool_key_hash, staking_key, credential_tag, utxo_stake, reward_stake,
    total_stake, registered, pool_delegation_slot,
    pool_delegation_block_index, pool_delegation_cert_index, updated_slot
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			row.PoolKeyHash,
			row.StakingKey,
			row.CredentialTag,
			strconv.FormatUint(uint64(row.UtxoStake), 10),
			strconv.FormatUint(uint64(row.RewardStake), 10),
			strconv.FormatUint(uint64(row.TotalStake), 10),
			row.Registered,
			row.PoolDelegationSlot,
			row.PoolDelegationBlockIndex,
			row.PoolDelegationCertIndex,
			row.UpdatedSlot,
		)
		require.NoError(t, err)
	}
}

// TestCalculateStakeDistribution_NonZeroStake verifies that the calculator
// returns non-zero stake values when delegation data and live UTxOs exist.
// This is a regression test for the critical bug where GetStakeByPools
// returned zero for all pools, blocking block production.
func TestCalculateStakeDistribution_NonZeroStake(t *testing.T) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)

	// Pool A: 28-byte key hash
	poolAHash := []byte("poolA_12345678901234567890AB")

	// Seed Pool A with two delegators
	seedPoolAndDelegations(t, db, poolAHash, []struct {
		stakingKey  []byte
		utxoAmounts []types.Uint64
	}{
		{
			// Alice: 5 ADA + 3 ADA = 8 ADA
			stakingKey:  []byte("alice_staking_key_1234567890"),
			utxoAmounts: []types.Uint64{5000000, 3000000},
		},
		{
			// Bob: 10 ADA
			stakingKey:  []byte("bob___staking_key_1234567890"),
			utxoAmounts: []types.Uint64{10000000},
		},
	}, 500)

	// Pool B: 28-byte key hash
	poolBHash := []byte("poolB_12345678901234567890AB")

	// Seed Pool B with one delegator
	seedPoolAndDelegations(t, db, poolBHash, []struct {
		stakingKey  []byte
		utxoAmounts []types.Uint64
	}{
		{
			// Carol: 20 ADA
			stakingKey:  []byte("carol_staking_key_1234567890"),
			utxoAmounts: []types.Uint64{20000000},
		},
	}, 500)

	// A registered pool with no delegators remains a committee candidate.
	poolCHash := []byte("poolC_12345678901234567890AB")
	seedPoolAndDelegations(t, db, poolCHash, nil, 500)

	// Calculate stake distribution at slot 1000
	calc := NewCalculator(dbadapter.New(db), nil)
	dist, err := calculateHistoricalStakeForTest(t, calc, 1000)
	require.NoError(t, err)

	// Verify non-zero total stake (the critical assertion)
	require.NotZero(t, dist.TotalStake,
		"CRITICAL: TotalStake must not be zero when delegations exist")

	// Verify total pools
	require.Equal(t, uint64(3), dist.TotalPools,
		"expected all 3 active pools, including the zero-stake pool")

	// Verify per-pool stakes
	var poolAKey lcommon.PoolKeyHash
	copy(poolAKey[:], poolAHash)
	var poolBKey lcommon.PoolKeyHash
	copy(poolBKey[:], poolBHash)
	var poolCKey lcommon.PoolKeyHash
	copy(poolCKey[:], poolCHash)

	// Pool A: Alice (5M + 3M) + Bob (10M) = 18M lovelace
	require.Equal(t, uint64(18000000), dist.PoolStakes[poolAKey],
		"pool A stake should be sum of Alice and Bob UTxOs")

	// Pool B: Carol (20M) = 20M lovelace
	require.Equal(t, uint64(20000000), dist.PoolStakes[poolBKey],
		"pool B stake should be Carol's UTxO")
	require.Contains(t, dist.PoolStakes, poolCKey)
	require.Zero(t, dist.PoolStakes[poolCKey],
		"pool C should remain a zero-stake candidate")

	// Total: 18M + 20M = 38M
	require.Equal(t, uint64(38000000), dist.TotalStake,
		"total stake should be sum of all pool stakes")

	// Verify delegator counts
	require.Equal(t, uint64(2), dist.DelegatorCount[poolAKey],
		"pool A should have 2 delegators")
	require.Equal(t, uint64(1), dist.DelegatorCount[poolBKey],
		"pool B should have 1 delegator")
}

// TestCalculateStakeDistribution_UsesHistoricalDelegationAndRegistration
// verifies that the historical stake query resolves each credential's
// delegation/registration state from certificate history as of the query
// slot, rather than the current live state, and that a delegation cert
// older than the most recent registration cert (a re-registration without a
// fresh delegation) does not count as an active delegation.
func TestCalculateStakeDistribution_UsesHistoricalDelegationAndRegistration(
	t *testing.T,
) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)
	raw := snapshotSQLDB(t, db)

	poolAHash := []byte("poolA_hist_12345678901234567")
	poolBHash := []byte("poolB_hist_12345678901234567")
	stakeKey := []byte("hist__staking_key_1234567890")

	seedPoolAndDelegations(t, db, poolAHash, nil, 50)
	seedPoolAndDelegations(t, db, poolBHash, nil, 50)

	regCertID := seedCertificate(
		t,
		raw,
		100,
		0,
		0,
		lcommon.CertificateTypeStakeRegistration,
	)
	seedStakeRegistration(t, raw, models.StakeRegistration{
		StakingKey:    stakeKey,
		AddedSlot:     100,
		CertificateID: regCertID,
	})

	delegationACertID := seedCertificate(
		t,
		raw,
		100,
		0,
		1,
		lcommon.CertificateTypeStakeDelegation,
	)
	seedStakeDelegation(t, raw, models.StakeDelegation{
		StakingKey:    stakeKey,
		PoolKeyHash:   poolAHash,
		AddedSlot:     100,
		CertificateID: delegationACertID,
	})

	delegationBCertID := seedCertificate(
		t,
		raw,
		300,
		0,
		0,
		lcommon.CertificateTypeStakeDelegation,
	)
	seedStakeDelegation(t, raw, models.StakeDelegation{
		StakingKey:    stakeKey,
		PoolKeyHash:   poolBHash,
		AddedSlot:     300,
		CertificateID: delegationBCertID,
	})

	deregCertID := seedCertificate(
		t,
		raw,
		500,
		0,
		0,
		lcommon.CertificateTypeStakeDeregistration,
	)
	seedStakeDeregistration(t, raw, models.StakeDeregistration{
		StakingKey:    stakeKey,
		AddedSlot:     500,
		CertificateID: deregCertID,
	})

	reregCertID := seedCertificate(
		t,
		raw,
		600,
		0,
		0,
		lcommon.CertificateTypeStakeRegistration,
	)
	seedStakeRegistration(t, raw, models.StakeRegistration{
		StakingKey:    stakeKey,
		AddedSlot:     600,
		CertificateID: reregCertID,
	})

	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId:       []byte("tx_hist_123456789012345678901234"),
		OutputIdx:  0,
		StakingKey: stakeKey,
		Amount:     10000000,
		AddedSlot:  100,
	}), "create delegated utxo")
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			StakingKey: stakeKey,
			Pool:       poolBHash,
			AddedSlot:  600,
			Active:     true,
		}),
		"create current account row",
	)

	// A bootstrap/imported-style account: it has registration certificate
	// history but no delegation certificate at all, only a denormalized
	// Account row pointing at pool B. Since it has certificate history at
	// all (the registration), the account-row delegation fallback (reserved
	// for genuinely history-less imported accounts) does not apply to it,
	// so it must never contribute stake.
	bootstrapKey := []byte("hist_bootstrap_key_123456789")
	bootstrapRegCertID := seedCertificate(
		t,
		raw,
		610,
		0,
		0,
		lcommon.CertificateTypeStakeRegistration,
	)
	seedStakeRegistration(t, raw, models.StakeRegistration{
		StakingKey:    bootstrapKey,
		AddedSlot:     610,
		CertificateID: bootstrapRegCertID,
	})
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			StakingKey: bootstrapKey,
			Pool:       poolBHash,
			AddedSlot:  610,
			Active:     true,
		}),
		"create bootstrap current account row",
	)
	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId:       []byte("tx_boot_123456789012345678901234"),
		OutputIdx:  0,
		StakingKey: bootstrapKey,
		Amount:     20000000,
		AddedSlot:  100,
	}), "create bootstrap utxo")

	calc := NewCalculator(dbadapter.New(db), nil)

	dist, err := calculateHistoricalStakeForTest(t, calc, 200)
	require.NoError(t, err)
	var poolAKey lcommon.PoolKeyHash
	copy(poolAKey[:], poolAHash)
	require.Equal(t, uint64(10000000), dist.PoolStakes[poolAKey])
	require.Equal(t, uint64(10000000), dist.TotalStake)

	dist, err = calculateHistoricalStakeForTest(t, calc, 400)
	require.NoError(t, err)
	var poolBKey lcommon.PoolKeyHash
	copy(poolBKey[:], poolBHash)
	require.Equal(t, uint64(10000000), dist.PoolStakes[poolBKey])
	require.Equal(t, uint64(10000000), dist.TotalStake)

	dist, err = calculateHistoricalStakeForTest(t, calc, 650)
	require.NoError(t, err)
	require.Zero(t, dist.TotalStake)
	// Both registrations are still active at this slot. The pools remain in
	// the leader-election distribution with zero stake, while the re-registered
	// credential contributes neither stake nor a delegator count.
	require.Equal(t, uint64(2), dist.TotalPools)
	require.Equal(t, uint64(0), dist.PoolStakes[poolAKey])
	require.Equal(t, uint64(0), dist.PoolStakes[poolBKey])
	require.Empty(t, dist.DelegatorCount)
}

// TestCalculateStakeDistribution_HistoricalUtxoLiveness verifies that stake
// distribution uses UTxO liveness at the snapshot slot rather than today's live
// UTxO set.
func TestCalculateStakeDistribution_HistoricalUtxoLiveness(t *testing.T) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)

	poolHash := []byte("poolC_12345678901234567890AB")
	stakeKey := []byte("dave__staking_key_1234567890")

	seedPoolAndDelegations(t, db, poolHash, nil, 100)

	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			StakingKey: stakeKey,
			Pool:       poolHash,
			AddedSlot:  100,
			Active:     true,
		}),
	)

	// Create one live UTxO (5 ADA), one UTxO spent after the earlier
	// snapshot slot (10 ADA), and one UTxO created after that slot (20 ADA).
	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId:        []byte("tx_live_34567890123456789012345678901234"),
		OutputIdx:   0,
		StakingKey:  stakeKey,
		Amount:      5000000,
		AddedSlot:   100,
		DeletedSlot: 0, // live
	}))

	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId:        []byte("tx_spent_4567890123456789012345678901234"),
		OutputIdx:   0,
		StakingKey:  stakeKey,
		Amount:      10000000,
		AddedSlot:   100,
		DeletedSlot: 500, // spent at slot 500
	}))

	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId:        []byte("tx_late_4567890123456789012345678901234"),
		OutputIdx:   0,
		StakingKey:  stakeKey,
		Amount:      20000000,
		AddedSlot:   700,
		DeletedSlot: 0,
	}))

	calc := NewCalculator(dbadapter.New(db), nil)
	var poolKey lcommon.PoolKeyHash
	copy(poolKey[:], poolHash)

	dist, err := calculateHistoricalStakeForTest(t, calc, 400)
	require.NoError(t, err)

	// At slot 400 the spent-at-500 UTxO is still live, while the
	// added-at-700 UTxO does not exist yet.
	require.Equal(t, uint64(15000000), dist.PoolStakes[poolKey],
		"snapshot before spend should include UTxOs live at that slot only")
	require.Equal(t, uint64(15000000), dist.TotalStake,
		"total stake should use snapshot-slot UTxO liveness")

	dist, err = calculateHistoricalStakeForTest(t, calc, 1000)
	require.NoError(t, err)

	// At slot 1000 the spent UTxO is gone and the late UTxO is live.
	require.Equal(t, uint64(25000000), dist.PoolStakes[poolKey],
		"later snapshot should exclude spent UTxOs and include later outputs")
	require.Equal(t, uint64(25000000), dist.TotalStake,
		"total stake should reflect the later slot")
}

// TestCalculateStakeDistribution_InactiveAccountsExcluded verifies that
// inactive accounts (deregistered) are not counted in the distribution.
func TestCalculateStakeDistribution_InactiveAccountsExcluded(t *testing.T) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)
	raw := snapshotSQLDB(t, db)

	poolHash := []byte("poolD_12345678901234567890AB")
	activeKey := []byte("activ_staking_key_1234567890")
	inactiveKey := []byte("inact_staking_key_1234567890")

	seedPoolAndDelegations(t, db, poolHash, nil, 100)

	// Active account with 7 ADA UTxO
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			StakingKey: activeKey, Pool: poolHash, AddedSlot: 100, Active: true,
		}),
	)
	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId:      []byte("tx_activ_567890123456789012345678901234"),
		OutputIdx: 0, StakingKey: activeKey,
		Amount: 7000000, AddedSlot: 100,
	}))

	// Inactive account with 15 ADA UTxO. Create it as active, then exercise
	// the explicit deactivation path used by the ledger.
	inactiveAcct := models.Account{
		StakingKey: inactiveKey, Pool: poolHash, AddedSlot: 100, Active: true,
	}
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &inactiveAcct),
	)
	_, err := raw.Exec(
		"UPDATE account SET active = FALSE WHERE id = ?",
		inactiveAcct.ID,
	)
	require.NoError(t, err)
	require.NoError(t, db.CreateUtxo(context.Background(), nil, &models.Utxo{
		TxId:      []byte("tx_inact_567890123456789012345678901234"),
		OutputIdx: 0, StakingKey: inactiveKey,
		Amount: 15000000, AddedSlot: 100,
	}))

	// Calculate stake distribution
	calc := NewCalculator(dbadapter.New(db), nil)
	dist, err := calculateHistoricalStakeForTest(t, calc, 1000)
	require.NoError(t, err)

	var poolKey lcommon.PoolKeyHash
	copy(poolKey[:], poolHash)

	// Only active account's stake should be counted
	require.Equal(t, uint64(7000000), dist.PoolStakes[poolKey],
		"only active accounts should contribute to stake")
	require.Equal(t, uint64(1), dist.DelegatorCount[poolKey],
		"only active account should be counted as delegator")
}

// TestCalculateStakeDistribution_SpentUtxosExcluded verifies that spent
// UTxOs (deleted_slot != 0) are not counted in the stake distribution.
func TestCalculateStakeDistribution_SpentUtxosExcluded(t *testing.T) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)

	poolHash := []byte("poolC_12345678901234567890AB")
	stakeKey := bytes.Repeat([]byte{0xdc}, 28)
	zeroStakeKey := bytes.Repeat([]byte{0x0c}, 28)

	seedPoolAndDelegations(t, db, poolHash, nil, 100)

	account := models.Account{
		StakingKey: stakeKey,
		Pool:       poolHash,
		AddedSlot:  100,
		Active:     true,
	}
	require.NoError(t, db.CreateAccount(context.Background(), nil, &account))
	zeroStakeAccount := models.Account{
		StakingKey: zeroStakeKey,
		Pool:       poolHash,
		AddedSlot:  100,
		Active:     true,
	}
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &zeroStakeAccount),
	)

	// Create one live UTxO (5 ADA) and one spent UTxO (10 ADA)
	liveUtxo := models.Utxo{
		TxId:        []byte("tx_live_34567890123456789012345678901234"),
		OutputIdx:   0,
		StakingKey:  stakeKey,
		Amount:      5000000,
		AddedSlot:   100,
		DeletedSlot: 0, // live
	}
	require.NoError(t, db.CreateUtxo(context.Background(), nil, &liveUtxo))

	spentUtxo := models.Utxo{
		TxId:        []byte("tx_spent_4567890123456789012345678901234"),
		OutputIdx:   0,
		StakingKey:  stakeKey,
		Amount:      10000000,
		AddedSlot:   100,
		DeletedSlot: 500, // spent at slot 500
	}
	require.NoError(t, db.CreateUtxo(context.Background(), nil, &spentUtxo))

	calc := NewCalculator(dbadapter.New(db), nil)
	var poolKey lcommon.PoolKeyHash
	copy(poolKey[:], poolHash)

	dist, err := calculateHistoricalStakeForTest(t, calc, 1000)
	require.NoError(t, err)

	// Only the live UTxO (5 ADA) should be counted
	require.Equal(t, uint64(5000000), dist.PoolStakes[poolKey],
		"only live UTxOs should contribute to stake")
	require.Equal(t, uint64(5000000), dist.TotalStake,
		"total stake should exclude spent UTxOs")
	require.Equal(t, uint64(2), dist.DelegatorCount[poolKey],
		"zero-stake registered delegators should still be counted")
	require.Empty(t, dist.StakeInputs,
		"historical stake distribution does not include reward input rows")
}

// TestCalculateStakeDistribution_EmptyDatabase verifies that the calculator
// handles the case where no pools exist gracefully.
func TestCalculateStakeDistribution_EmptyDatabase(t *testing.T) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)

	calc := NewCalculator(dbadapter.New(db), nil)
	dist, err := calculateHistoricalStakeForTest(t, calc, 1000)
	require.NoError(t, err)

	require.Zero(t, dist.TotalStake, "empty database should have zero stake")
	require.Zero(t, dist.TotalPools, "empty database should have zero pools")
	require.Empty(
		t,
		dist.PoolStakes,
		"empty database should have no pool stakes",
	)
}

func seedBoundaryPathFixture(
	t *testing.T,
	db *database.Database,
) ([]byte, []byte) {
	t.Helper()
	seedSnapshotEpoch(t, db)

	poolHash := bytes.Repeat([]byte{0xa6}, 28)
	expiredKey := bytes.Repeat([]byte{0x16}, 28)
	seedPoolAndDelegations(t, db, poolHash, []struct {
		stakingKey  []byte
		utxoAmounts []types.Uint64
	}{
		{
			stakingKey:  bytes.Repeat([]byte{0x14}, 28),
			utxoAmounts: []types.Uint64{100},
		},
		{
			stakingKey:  expiredKey,
			utxoAmounts: []types.Uint64{40},
		},
		{
			stakingKey: bytes.Repeat([]byte{0x15}, 28),
		},
	}, 100)
	raw := snapshotSQLDB(t, db)
	_, err := raw.Exec(
		"UPDATE account SET expiration_epoch = 2 WHERE staking_key = ?",
		expiredKey,
	)
	require.NoError(t, err)
	return poolHash, expiredKey
}

func TestCalculateEpochBoundaryStakeLivePathExcludesExpiredAccount(
	t *testing.T,
) {
	t.Parallel()

	db := setupTestDB(t)
	poolHash, expiredKey := seedBoundaryPathFixture(t, db)

	calc := NewCalculator(dbadapter.New(db), nil)
	txn := db.Transaction(context.Background(), false)
	defer func() { _ = txn.Commit() }()
	dist, err := calc.calculateStakeDistributionInTxn(
		context.Background(), txn, 100, 0, 3,
	)
	require.NoError(t, err)

	var pool lcommon.PoolKeyHash
	copy(pool[:], poolHash)
	require.Equal(t, uint64(100), dist.PoolStakes[pool])
	require.Equal(
		t,
		uint64(2),
		dist.DelegatorCount[pool],
		"the expired credential is excluded while the active zero-stake credential counts",
	)
	require.Equal(t, uint64(100), dist.TotalStake)
	require.Len(t, dist.StakeInputs, 1)
	require.NotEqual(t, expiredKey, dist.StakeInputs[0].StakingKey)
}

func TestCalculateEpochBoundaryStakePathsAgree(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name             string
		expiryEpoch      uint64
		inactivityPeriod uint64
	}{
		{name: "CIP-0163 gate off"},
		{
			name:             "CIP-0163 gate on",
			expiryEpoch:      3,
			inactivityPeriod: 2,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			db := setupTestDB(t)
			seedBoundaryPathFixture(t, db)
			calc := NewCalculator(dbadapter.New(db), nil)

			require.NoError(t, db.SetTip(ochainsync.Tip{
				Point: ocommon.Point{
					Slot: 100,
					Hash: bytes.Repeat([]byte{0x01}, 32),
				},
				BlockNumber: 1,
			}, nil))
			liveTxn := db.Transaction(context.Background(), false)
			live, err := calc.calculateBoundaryStakeDistributionInTxn(
				context.Background(),
				liveTxn,
				100,
				0,
				test.expiryEpoch,
				test.inactivityPeriod,
			)
			require.NoError(t, err)
			require.NoError(t, liveTxn.Commit())

			require.NoError(t, db.SetTip(ochainsync.Tip{
				Point: ocommon.Point{
					Slot: 101,
					Hash: bytes.Repeat([]byte{0x02}, 32),
				},
				BlockNumber: 2,
			}, nil))
			historicalTxn := db.Transaction(context.Background(), false)
			historical, err := calc.calculateBoundaryStakeDistributionInTxn(
				context.Background(),
				historicalTxn,
				100,
				0,
				test.expiryEpoch,
				test.inactivityPeriod,
			)
			require.NoError(t, err)
			require.NoError(t, historicalTxn.Commit())

			require.Equal(t, live.PoolStakes, historical.PoolStakes)
			require.Equal(t, live.DelegatorCount, historical.DelegatorCount)
			require.Equal(t, live.TotalStake, historical.TotalStake)
		})
	}
}

func TestCalculateEpochBoundaryStakeUsesLiveAggregate(t *testing.T) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)

	poolHash := bytes.Repeat([]byte{0xa7}, 28)
	positiveKey := bytes.Repeat([]byte{0x17}, 28)
	zeroKey := bytes.Repeat([]byte{0x18}, 28)
	seedPoolAndDelegations(t, db, poolHash, []struct {
		stakingKey  []byte
		utxoAmounts []types.Uint64
	}{
		{
			stakingKey:  positiveKey,
			utxoAmounts: []types.Uint64{50},
		},
		{
			stakingKey: zeroKey,
		},
	}, 100)

	// Make the maintained live aggregate deliberately differ from the
	// historical UTxO reconstruction. The authoritative SNAP-point path must
	// consume this table directly; rebuilding history here hangs ledger apply
	// at the epoch boundary.
	raw := snapshotSQLDB(t, db)
	_, err := raw.Exec(
		"UPDATE reward_live_stake SET total_stake = '75' WHERE staking_key = ?",
		positiveKey,
	)
	require.NoError(t, err)
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.Point{
			Slot: 100,
			Hash: bytes.Repeat([]byte{0x01}, 32),
		},
		BlockNumber: 1,
	}, nil))

	calc := NewCalculator(dbadapter.New(db), nil)
	txn := db.Transaction(context.Background(), false)
	defer func() { _ = txn.Commit() }()
	dist, err := calc.calculateBoundaryStakeDistributionInTxn(
		context.Background(), txn, 100, 0, 0, 0,
	)
	require.NoError(t, err)

	var pool lcommon.PoolKeyHash
	copy(pool[:], poolHash)
	require.Equal(t, uint64(75), dist.PoolStakes[pool])
	require.Equal(t, uint64(2), dist.DelegatorCount[pool],
		"zero-stake registered credentials still count as delegators")
	require.Equal(t, uint64(75), dist.TotalStake)
	require.Len(t, dist.StakeInputs, 1,
		"zero-stake credentials are not persisted as reward inputs")
}

func TestCalculateEpochBoundaryStakeUsesHistoricalFallback(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name   string
		setTip bool
	}{
		{
			name:   "tip beyond requested slot",
			setTip: true,
		},
		{
			name: "no persisted tip",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			db := setupTestDB(t)
			seedSnapshotEpoch(t, db)

			poolHash := bytes.Repeat([]byte{0xa8}, 28)
			positiveKey := bytes.Repeat([]byte{0x19}, 28)
			zeroKey := bytes.Repeat([]byte{0x1a}, 28)
			seedPoolAndDelegations(t, db, poolHash, []struct {
				stakingKey  []byte
				utxoAmounts []types.Uint64
			}{
				{
					stakingKey:  positiveKey,
					utxoAmounts: []types.Uint64{50},
				},
				{
					stakingKey: zeroKey,
				},
			}, 100)

			// Deliberately differ from the historical UTxO reconstruction so
			// the selected branch is observable.
			raw := snapshotSQLDB(t, db)
			_, err := raw.Exec(
				"UPDATE reward_live_stake SET total_stake = '75' WHERE staking_key = ?",
				positiveKey,
			)
			require.NoError(t, err)
			if test.setTip {
				require.NoError(t, db.SetTip(ochainsync.Tip{
					Point: ocommon.Point{
						Slot: 101,
						Hash: bytes.Repeat([]byte{0x02}, 32),
					},
					BlockNumber: 2,
				}, nil))
			}

			calc := NewCalculator(dbadapter.New(db), nil)
			txn := db.Transaction(context.Background(), false)
			defer func() { _ = txn.Commit() }()
			dist, err := calc.calculateBoundaryStakeDistributionInTxn(
				context.Background(), txn, 100, 0, 0, 0,
			)
			require.NoError(t, err)

			var pool lcommon.PoolKeyHash
			copy(pool[:], poolHash)
			require.Equal(t, uint64(50), dist.PoolStakes[pool])
			require.Equal(t, uint64(2), dist.DelegatorCount[pool])
			require.Equal(t, uint64(50), dist.TotalStake)
			require.Len(t, dist.StakeInputs, 1)
		})
	}
}

func TestCalculateStakeDistributionRejectsPoolStakeOverflow(t *testing.T) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)

	poolHash := bytes.Repeat([]byte{0xee}, 28)
	seedPoolAndDelegations(t, db, poolHash, nil, 100)
	seedRewardLiveStake(t, snapshotSQLDB(t, db), []models.RewardLiveStake{
		{
			CredentialTag:            0,
			StakingKey:               bytes.Repeat([]byte{0x01}, 28),
			PoolKeyHash:              poolHash,
			TotalStake:               types.Uint64(math.MaxUint64),
			Registered:               true,
			PoolDelegationSlot:       100,
			PoolDelegationBlockIndex: 0,
			PoolDelegationCertIndex:  0,
		},
		{
			CredentialTag:            0,
			StakingKey:               bytes.Repeat([]byte{0x02}, 28),
			PoolKeyHash:              poolHash,
			TotalStake:               1,
			Registered:               true,
			PoolDelegationSlot:       100,
			PoolDelegationBlockIndex: 0,
			PoolDelegationCertIndex:  0,
		},
	})

	calc := NewCalculator(dbadapter.New(db), nil)
	txn := db.Transaction(context.Background(), false)
	defer func() { _ = txn.Commit() }()
	dist, err := calc.calculateStakeDistributionInTxn(
		context.Background(),
		txn,
		1000,
		0,
		0,
	)
	require.ErrorContains(t, err, "delegated stake overflow")
	require.Nil(t, dist)
}

func TestCalculateStakeDistributionRejectsTotalStakeOverflow(t *testing.T) {
	t.Parallel()

	db := setupTestDB(t)
	seedSnapshotEpoch(t, db)

	poolA := bytes.Repeat([]byte{0xea}, 28)
	poolB := bytes.Repeat([]byte{0xeb}, 28)
	seedPoolAndDelegations(t, db, poolA, nil, 100)
	seedPoolAndDelegations(t, db, poolB, nil, 100)
	seedRewardLiveStake(t, snapshotSQLDB(t, db), []models.RewardLiveStake{
		{
			CredentialTag:            0,
			StakingKey:               bytes.Repeat([]byte{0x03}, 28),
			PoolKeyHash:              poolA,
			TotalStake:               types.Uint64(math.MaxUint64),
			Registered:               true,
			PoolDelegationSlot:       100,
			PoolDelegationBlockIndex: 0,
			PoolDelegationCertIndex:  0,
		},
		{
			CredentialTag:            0,
			StakingKey:               bytes.Repeat([]byte{0x04}, 28),
			PoolKeyHash:              poolB,
			TotalStake:               1,
			Registered:               true,
			PoolDelegationSlot:       100,
			PoolDelegationBlockIndex: 0,
			PoolDelegationCertIndex:  0,
		},
	})

	calc := NewCalculator(dbadapter.New(db), nil)
	txn := db.Transaction(context.Background(), false)
	defer func() { _ = txn.Commit() }()
	dist, err := calc.calculateStakeDistributionInTxn(
		context.Background(),
		txn,
		1000,
		0,
		0,
	)
	require.ErrorContains(t, err, "total active stake overflow")
	require.Nil(t, dist)
}

func TestDedupeStakeInputsIsIndependentOfInputOrder(t *testing.T) {
	t.Parallel()

	poolA := bytes.Repeat([]byte{0x11}, 28)
	poolB := bytes.Repeat([]byte{0x22}, 28)
	credential := bytes.Repeat([]byte{0x31}, 28)
	rows := []StakeInput{
		{PoolKeyHash: poolB, StakingKey: credential, Stake: 70},
		{PoolKeyHash: poolA, StakingKey: credential, Stake: 40},
	}
	first := dedupeStakeInputs(rows)
	second := dedupeStakeInputs([]StakeInput{rows[1], rows[0]})
	require.Equal(t, first, second)
	require.Len(t, first, 1)
	require.Equal(t, poolB, first[0].PoolKeyHash)
	require.Equal(t, uint64(70), first[0].Stake)
}

func TestDedupeStakeInputsTieBreaks(t *testing.T) {
	t.Parallel()

	credential := bytes.Repeat([]byte{0x32}, 28)
	poolA := bytes.Repeat([]byte{0x11}, 28)
	poolB := bytes.Repeat([]byte{0x22}, 28)

	t.Run("registered preference", func(t *testing.T) {
		got := dedupeStakeInputs([]StakeInput{
			{PoolKeyHash: poolA, StakingKey: credential, Stake: 40},
			{
				PoolKeyHash: poolA,
				StakingKey:  credential,
				Stake:       40,
				Registered:  true,
			},
		})
		require.Len(t, got, 1)
		require.True(t, got[0].Registered)
	})

	t.Run("greatest stake then pool", func(t *testing.T) {
		got := dedupeStakeInputs([]StakeInput{
			{PoolKeyHash: poolB, StakingKey: credential, Stake: 40},
			{PoolKeyHash: poolA, StakingKey: credential, Stake: 70},
			{PoolKeyHash: poolB, StakingKey: credential, Stake: 70},
		})
		require.Len(t, got, 1)
		require.Equal(t, poolB, got[0].PoolKeyHash)
		require.Equal(t, uint64(70), got[0].Stake)
	})
}

func TestHistoricalBoundaryStakeIncludesUntickedClosure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		collateralReturn bool
	}{{"output", false}, {"collateral return", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runHistoricalBoundaryStakeIncludesUntickedClosure(t, tc.collateralReturn)
		})
	}
}

func runHistoricalBoundaryStakeIncludesUntickedClosure(t *testing.T, collateralReturn bool) {
	t.Helper()
	db := setupTestDB(t)
	seedEpochs(t, db, []models.Epoch{{EpochId: 0, StartSlot: 0, LengthInSlots: 1000}})
	poolHash := bytes.Repeat([]byte{0x81}, 28)
	key := bytes.Repeat([]byte{0x82}, 28)
	seedPoolAndDelegations(t, db, poolHash, []struct {
		stakingKey  []byte
		utxoAmounts []types.Uint64
	}{{stakingKey: key, utxoAmounts: []types.Uint64{1_000_000}}}, 900)
	raw := snapshotSQLDB(t, db)
	closureHash := bytes.Repeat([]byte{0x83}, 32)
	rankingHash := bytes.Repeat([]byte{0x84}, 32)
	for _, hash := range [][]byte{closureHash, rankingHash} {
		_, err := testutil.ExecTransactionInsert(raw, `INSERT INTO "transaction" (hash, slot, fee, collateral_fee, valid, block_index) VALUES (?, 1020, '200000', '0', TRUE, 0)`, hash)
		require.NoError(t, err)
	}
	_, err := raw.Exec(`INSERT INTO leios_transaction_context (transaction_id, slot) SELECT id, 990 FROM "transaction" WHERE hash = ?`, closureHash)
	require.NoError(t, err)
	_, err = raw.Exec(`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) SELECT id, (SELECT id FROM "transaction" WHERE hash = ?), 1020 FROM utxo WHERE staking_key_id = (SELECT id FROM credential WHERE hash = ?)`, closureHash, key)
	require.NoError(t, err)
	for i, hash := range [][]byte{closureHash, rankingHash} {
		var id uint
		require.NoError(t, raw.QueryRow(`SELECT id FROM "transaction" WHERE hash = ?`, hash).Scan(&id))
		output := &models.Utxo{
			TransactionID: &id, TxId: hash, StakingKey: key,
			AddedSlot: 1020, Amount: types.Uint64(2_000_000 + i*1_000_000),
		}
		if i == 0 && collateralReturn {
			output.TransactionID = nil
			output.CollateralReturnForTxID = &id
			_, err := raw.Exec(`UPDATE applied_transaction SET valid = FALSE WHERE tx_id = ?`, id)
			require.NoError(t, err)
		}
		require.NoError(t, db.CreateUtxo(t.Context(), nil, output))
	}
	calc := NewCalculator(dbadapter.New(db), nil)
	txn := db.Transaction(t.Context(), false)
	defer txn.Rollback() //nolint:errcheck
	dist, err := calc.calculateHistoricalBoundaryStakeDistributionInTxn(
		context.Background(), txn, 999, 1000, 0, 0, nil,
	)
	require.NoError(t, err)
	var pool lcommon.PoolKeyHash
	copy(pool[:], poolHash)
	require.Equal(t, uint64(2_000_000), dist.PoolStakes[pool], "SNAP includes closure outputs and spent inputs, before the ranking body's effects")
	require.Equal(t, uint64(2_000_000), dist.TotalStake)
	require.Len(t, dist.StakeInputs, 1)
	require.Equal(t, uint64(2_000_000), uint64(dist.StakeInputs[0].Stake))
}

func TestUntickedPoolRegistrationUsesContextAtBoundary(t *testing.T) {
	t.Parallel()
	db := setupTestDB(t)
	seedEpochs(t, db, []models.Epoch{{EpochId: 0, StartSlot: 0, LengthInSlots: 1000}})
	poolHash := bytes.Repeat([]byte{0x91}, 28)
	pool := lcommon.PoolKeyHash(poolHash)
	hash := bytes.Repeat([]byte{0x92}, 32)
	tx := mockledger.NewTransactionBuilder().WithCertificates(&lcommon.PoolRegistrationCertificate{
		CertType: uint(lcommon.CertificateTypePoolRegistration),
		Operator: pool,
		Pledge:   1_000_000,
		Cost:     340_000_000,
		Margin:   cbor.Rat{Rat: big.NewRat(1, 100)},
	})
	tx.WithId(hash)
	tx.WithValid(true)
	require.NoError(t, db.Metadata().SetTransactionLeiosClosureInContext(
		tx, ocommon.NewPoint(1020, hash), 0, map[int]uint64{0: 0}, true, 990, nil, 0,
	))
	keys, err := db.Metadata().GetActivePoolKeyHashesAtSlot(999, nil)
	require.NoError(t, err)
	require.Equal(t, [][]byte{poolHash}, keys)
	registrations, err := db.Metadata().GetPoolRegistrationsEffectiveForEpoch([]lcommon.PoolKeyHash{pool}, 0, 0, 999, nil)
	require.NoError(t, err)
	require.Len(t, registrations, 1)
	require.Equal(t, uint64(990), registrations[0].AddedSlot, "key age resolves in the unticked epoch")
	registrations, err = db.Metadata().GetPoolRegistrationsAppliedAtSlot([]lcommon.PoolKeyHash{pool}, 999, math.MaxUint64, nil)
	require.NoError(t, err)
	require.Len(t, registrations, 1)
	require.Equal(t, uint64(990), registrations[0].AddedSlot)
}
