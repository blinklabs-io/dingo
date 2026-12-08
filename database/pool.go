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

package database

import (
	"context"
	"fmt"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/nodesettings"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// RestorePoolStateAtSlot reverts pool state to the given slot. Pools
// registered only after the slot are deleted; remaining pools have their
// denormalized fields restored from the most recent registration at or
// before the slot.
func (d *Database) RestorePoolStateAtSlot(
	ctx context.Context,
	slot uint64,
	txn *Txn,
) error {
	if err := d.requireStore("RestorePoolStateAtSlot"); err != nil {
		return err
	}
	return d.withMetadataWriteTxn(ctx, txn, func(txn *Txn) error {
		if err := d.metadata.RestorePoolStateAtSlot(
			slot,
			txn.Metadata(),
		); err != nil {
			return fmt.Errorf(
				"failed to restore pool state at slot %d: %w",
				slot,
				err,
			)
		}
		return nil
	})
}

// GetPool returns a pool by its key hash
func (d *Database) GetPool(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	includeInactive bool,
	txn *Txn,
) (*models.Pool, error) {
	if d.poolsFromSource() {
		src, err := d.poolSourceOrErr()
		if err != nil {
			return nil, err
		}
		ret, err := src.Pool(pkh, includeInactive)
		if err != nil {
			return nil, err
		}
		if ret == nil {
			return nil, models.ErrPoolNotFound
		}
		return ret, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetPool"); err != nil {
		return nil, err
	}
	ret, err := d.metadata.GetPool(pkh, includeInactive, txn.Metadata())
	if err != nil {
		return nil, err
	}
	if ret == nil {
		return nil, models.ErrPoolNotFound
	}
	return ret, nil
}

// HasPoolRegistrationByStakeCredential reports whether any retained pool
// registration names the stake credential as its reward account or, for a key
// credential, as an owner.
func (d *Database) HasPoolRegistrationByStakeCredential(
	ctx context.Context,
	credentialTag uint8,
	stakingKey []byte,
	txn *Txn,
) (bool, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("HasPoolRegistrationByStakeCredential"); err != nil {
		return false, err
	}
	return d.metadata.HasPoolRegistrationByStakeCredential(
		credentialTag,
		stakingKey,
		txn.Metadata(),
	)
}

// ImportPool upserts a pool and creates a registration record. A supplied txn
// must be writable and include a metadata handle. When txn is nil a write
// transaction is opened, committed on success and rolled back on error via
// Txn.Do.
func (d *Database) ImportPool(
	ctx context.Context,
	txn *Txn,
	pool *models.Pool,
	reg *models.PoolRegistration,
) error {
	if d.poolsFromSource() {
		return errNoMetadataStore(nodesettings.FamilyPoolsHistory)
	}
	if txn != nil {
		if txn.Metadata() == nil {
			return fmt.Errorf("import pool: %w", types.ErrNilTxn)
		}
		if !txn.IsReadWrite() {
			return fmt.Errorf("import pool: %w", types.ErrTxnWrongType)
		}
		return d.metadata.ImportPool(pool, reg, txn.Metadata())
	}
	return d.MetadataTxn(ctx, true).Do(func(t *Txn) error {
		return d.metadata.ImportPool(pool, reg, t.Metadata())
	})
}

// UpdatePoolOpCertSequence records an observed op-cert sequence for a pool
// and updates the pool's denormalized maximum. The first counter written for
// a (pool, slot) wins; a different counter at that slot returns an opcert
// counter conflict error and rolls back the write transaction.
func (d *Database) UpdatePoolOpCertSequence(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	sequence uint64,
	slot uint64,
	txn *Txn,
) error {
	if err := d.checkMetadataStore(nodesettings.FamilyOpCerts); err != nil {
		return err
	}
	return d.withMetadataWriteTxn(ctx, txn, func(txn *Txn) error {
		if err := d.metadata.UpdatePoolOpCertSequence(
			pkh,
			sequence,
			slot,
			txn.Metadata(),
		); err != nil {
			return err
		}
		return nil
	})
}

// UpdatePoolOpCertSequenceBatched queues an observed op-cert sequence in acc.
// FlushBatch writes every queued observation and advances each pool's
// denormalized maximum inside txn.
func (d *Database) UpdatePoolOpCertSequenceBatched(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	sequence uint64,
	slot uint64,
	acc BatchAccumulator,
	txn *Txn,
) error {
	if err := d.checkMetadataStore(nodesettings.FamilyOpCerts); err != nil {
		return err
	}
	if txn == nil || txn.Metadata() == nil {
		return types.ErrNilTxn
	}
	return d.withMetadataWriteTxn(ctx, txn, func(txn *Txn) error {
		return d.metadata.UpdatePoolOpCertSequenceBatched(
			pkh,
			sequence,
			slot,
			acc,
			txn.Metadata(),
		)
	})
}

// LatestPoolOpCertSequence returns the highest observed op-cert sequence for
// a pool.
func (d *Database) LatestPoolOpCertSequence(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	txn *Txn,
) (uint64, bool, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("LatestPoolOpCertSequence"); err != nil {
		return 0, false, err
	}
	return d.metadata.LatestPoolOpCertSequence(pkh, txn.Metadata())
}

// LatestPoolOpCertSequenceAfter returns the highest observed op-cert sequence
// for a pool strictly after afterSlot.
func (d *Database) LatestPoolOpCertSequenceAfter(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	afterSlot uint64,
	txn *Txn,
) (uint64, bool, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("LatestPoolOpCertSequenceAfter"); err != nil {
		return 0, false, err
	}
	return d.metadata.LatestPoolOpCertSequenceAfter(
		pkh,
		afterSlot,
		txn.Metadata(),
	)
}

// LatestPoolOpCertSequenceAtOrBefore returns the highest observed op-cert
// sequence for a pool at or before slot. It provides a historical
// chain-dependent view without changing or restoring the live database tip.
func (d *Database) LatestPoolOpCertSequenceAtOrBefore(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	slot uint64,
	txn *Txn,
) (uint64, bool, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("LatestPoolOpCertSequenceAtOrBefore"); err != nil {
		return 0, false, err
	}
	return d.metadata.LatestPoolOpCertSequenceAtOrBefore(
		pkh,
		slot,
		txn.Metadata(),
	)
}

// LatestPoolOpCertSequenceInRange returns the highest observed op-cert
// sequence for a pool between the inclusive slot bounds.
func (d *Database) LatestPoolOpCertSequenceInRange(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	startSlot uint64,
	endSlot uint64,
	txn *Txn,
) (uint64, bool, error) {
	if startSlot > endSlot {
		return 0, false, nil
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("LatestPoolOpCertSequenceInRange"); err != nil {
		return 0, false, err
	}
	return d.metadata.LatestPoolOpCertSequenceInRange(
		pkh,
		startSlot,
		endSlot,
		txn.Metadata(),
	)
}

// PoolOpCertSequencesExistAtSlot reports whether any pool has an op-cert
// sequence row at exactly slot. Ledger validation reads it at the Mithril
// trust boundary to tell an imported certified counter map from one that was
// never imported.
func (d *Database) PoolOpCertSequencesExistAtSlot(
	ctx context.Context,
	slot uint64,
	txn *Txn,
) (bool, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("PoolOpCertSequencesExistAtSlot"); err != nil {
		return false, err
	}
	return d.metadata.PoolOpCertSequencesExistAtSlot(slot, txn.Metadata())
}

// LatestPoolOpCertSequences returns the highest observed op-cert sequence for
// every pool that has issued a block, keyed by pool key hash. This backs the
// GetChainDepState local-state-query, whose counters cover every cold key the
// chain has accepted a certificate for rather than only the active pools.
func (d *Database) LatestPoolOpCertSequences(
	ctx context.Context,
	txn *Txn,
) (map[string]uint64, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("LatestPoolOpCertSequences"); err != nil {
		return nil, err
	}
	return d.metadata.LatestPoolOpCertSequences(txn.Metadata())
}

// LatestPoolOpCertCounters returns each pool's highest observed op-cert
// sequence and the highest slot of any of its op-cert rows.
func (d *Database) LatestPoolOpCertCounters(
	ctx context.Context,
	txn *Txn,
) ([]models.PoolOpCertCounter, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("LatestPoolOpCertCounters"); err != nil {
		return nil, err
	}
	return d.metadata.LatestPoolOpCertCounters(txn.Metadata())
}

// LatestPoolOpCertSequencesAtOrBefore is LatestPoolOpCertSequences as the
// counters stood at slot.
func (d *Database) LatestPoolOpCertSequencesAtOrBefore(
	ctx context.Context,
	slot uint64,
	txn *Txn,
) (map[string]uint64, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("LatestPoolOpCertSequencesAtOrBefore"); err != nil {
		return nil, err
	}
	return d.metadata.LatestPoolOpCertSequencesAtOrBefore(
		slot,
		txn.Metadata(),
	)
}

// GetPools returns pools by key hash.
func (d *Database) GetPools(
	ctx context.Context,
	pkhs []lcommon.PoolKeyHash,
	txn *Txn,
) ([]models.Pool, error) {
	if len(pkhs) == 0 {
		return []models.Pool{}, nil
	}
	if d.poolsFromSource() {
		src, err := d.poolSourceOrErr()
		if err != nil {
			return nil, err
		}
		return src.Pools(pkhs)
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetPools"); err != nil {
		return nil, err
	}
	return d.metadata.GetPools(pkhs, txn.Metadata())
}

// GetPoolByVrfKeyHash retrieves the pool that currently claims the given
// VRF key hash, as of the given epoch's start slot. Returns nil if no
// active pool claims it. See metadata.MetadataStore's GetPoolByVrfKeyHash
// for the epoch-boundary deferral rule this respects.
func (d *Database) GetPoolByVrfKeyHash(
	ctx context.Context,
	vrfKeyHash []byte,
	epochStartSlot uint64,
	txn *Txn,
) (*models.Pool, error) {
	if d.poolsFromSource() {
		src, err := d.poolSourceOrErr()
		if err != nil {
			return nil, err
		}
		return src.PoolByVrfKeyHash(vrfKeyHash, epochStartSlot)
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetPoolByVrfKeyHash"); err != nil {
		return nil, err
	}
	return d.metadata.GetPoolByVrfKeyHash(
		vrfKeyHash,
		epochStartSlot,
		txn.Metadata(),
	)
}

// GetFuturePoolByVrfKeyHash retrieves the pool whose pending parameters claim
// the given VRF key hash during the current epoch.
func (d *Database) GetFuturePoolByVrfKeyHash(
	ctx context.Context,
	vrfKeyHash []byte,
	epochStartSlot uint64,
	txn *Txn,
) (*models.Pool, error) {
	if d.poolsFromSource() {
		src, err := d.poolSourceOrErr()
		if err != nil {
			return nil, err
		}
		return src.FuturePoolByVrfKeyHash(vrfKeyHash, epochStartSlot)
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetFuturePoolByVrfKeyHash"); err != nil {
		return nil, err
	}
	return d.metadata.GetFuturePoolByVrfKeyHash(
		vrfKeyHash,
		epochStartSlot,
		txn.Metadata(),
	)
}

// GetPoolByLeiosKey retrieves the pool whose active parameters claim the
// given BLS public key as of the current epoch's start slot.
func (d *Database) GetPoolByLeiosKey(
	ctx context.Context,
	publicKey []byte,
	epochStartSlot uint64,
	txn *Txn,
) (*models.Pool, error) {
	if d.poolsFromSource() {
		src, err := d.poolSourceOrErr()
		if err != nil {
			return nil, err
		}
		return src.PoolByLeiosKey(publicKey, epochStartSlot)
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetPoolByLeiosKey"); err != nil {
		return nil, err
	}
	return d.metadata.GetPoolByLeiosKey(
		publicKey,
		epochStartSlot,
		txn.Metadata(),
	)
}

// GetFuturePoolByLeiosKey retrieves the pool whose pending parameters claim
// the given BLS public key in the current epoch.
func (d *Database) GetFuturePoolByLeiosKey(
	ctx context.Context,
	publicKey []byte,
	epochStartSlot uint64,
	txn *Txn,
) (*models.Pool, error) {
	if d.poolsFromSource() {
		src, err := d.poolSourceOrErr()
		if err != nil {
			return nil, err
		}
		return src.FuturePoolByLeiosKey(publicKey, epochStartSlot)
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetFuturePoolByLeiosKey"); err != nil {
		return nil, err
	}
	return d.metadata.GetFuturePoolByLeiosKey(
		publicKey,
		epochStartSlot,
		txn.Metadata(),
	)
}

// GetActivePoolRelays returns all relays from currently active pools.
// This is used for ledger peer discovery.
func (d *Database) GetActivePoolRelays(
	ctx context.Context,
	txn *Txn,
) ([]models.PoolRegistrationRelay, error) {
	if d.poolsFromSource() {
		src, err := d.poolSourceOrErr()
		if err != nil {
			return nil, err
		}
		return src.ActivePoolRelays()
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetActivePoolRelays"); err != nil {
		return nil, err
	}
	return d.metadata.GetActivePoolRelays(txn.Metadata())
}

// GetStakeByPools returns delegated stake for multiple pools in a single
// query: pool key hash (as a string) to total stake, and to delegator count.
// A pool with no delegation maps to zero.
func (d *Database) GetStakeByPools(
	ctx context.Context,
	poolKeyHashes [][]byte,
	txn *Txn,
) (map[string]uint64, map[string]uint64, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetStakeByPools"); err != nil {
		return nil, nil, err
	}
	return d.metadata.GetStakeByPools(poolKeyHashes, txn.Metadata())
}

// GetActivePoolKeyHashes returns the key hashes of all currently active
// (registered, non-retired) stake pools. This backs the GetStakePools
// local-state-query.
func (d *Database) GetActivePoolKeyHashes(
	ctx context.Context,
	txn *Txn,
) ([][]byte, error) {
	if d.poolsFromSource() {
		src, err := d.poolSourceOrErr()
		if err != nil {
			return nil, err
		}
		return src.ActivePoolKeyHashes()
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetActivePoolKeyHashes"); err != nil {
		return nil, err
	}
	return d.metadata.GetActivePoolKeyHashes(txn.Metadata())
}

// GetActivePoolKeyHashesOrdered returns the key hashes of all currently
// active (registered, non-retired) stake pools, ordered oldest-first by
// each pool's earliest on-chain registration certificate. See
// metadata.MetadataStore.GetActivePoolKeyHashesOrdered for the full
// ordering semantics. This backs the Blockfrost pool_list endpoint.
func (d *Database) GetActivePoolKeyHashesOrdered(
	ctx context.Context,
	txn *Txn,
) ([][]byte, error) {
	if d.poolsFromSource() {
		return nil, errNoMetadataStore(nodesettings.FamilyPoolsHistory)
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetActivePoolKeyHashesOrdered"); err != nil {
		return nil, err
	}
	return d.metadata.GetActivePoolKeyHashesOrdered(txn.Metadata())
}

// GetPoolCertificateHistory returns the transaction hashes of a pool's
// registration and retirement certificates, in chronological order.
func (d *Database) GetPoolCertificateHistory(
	ctx context.Context,
	pkh lcommon.PoolKeyHash,
	txn *Txn,
) ([][]byte, [][]byte, error) {
	if d.poolsFromSource() {
		return nil, nil, errNoMetadataStore(nodesettings.FamilyPoolsHistory)
	}
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Release()
	}
	if err := d.requireStore("GetPoolCertificateHistory"); err != nil {
		return nil, nil, err
	}
	return d.metadata.GetPoolCertificateHistory(pkh, txn.Metadata())
}
