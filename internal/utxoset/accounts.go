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

package utxoset

import (
	"context"
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger"
)

func accountRow(a models.Account) badgerutxo.AccountRow {
	return badgerutxo.AccountRow{
		Tag:                       a.CredentialTag,
		Key:                       a.StakingKey,
		Pool:                      a.Pool,
		Drep:                      a.Drep,
		DrepType:                  uint8(a.DrepType), //nolint:gosec // a DRep type code
		Active:                    a.Active,
		Reward:                    uint64(a.Reward),
		AddedSlot:                 a.AddedSlot,
		CreatedSlot:               a.CreatedSlot,
		ExpirationEpoch:           a.ExpirationEpoch,
		InactivityActivation:      a.InactivityActivation,
		InactivityActivationEpoch: a.InactivityActivationEpoch,
	}
}

func accountModel(r badgerutxo.AccountRow) *models.Account {
	return &models.Account{
		StakingKey:                r.Key,
		CredentialTag:             r.Tag,
		Pool:                      r.Pool,
		Drep:                      r.Drep,
		DrepType:                  uint64(r.DrepType),
		Active:                    r.Active,
		Reward:                    types.Uint64(r.Reward),
		AddedSlot:                 r.AddedSlot,
		CreatedSlot:               r.CreatedSlot,
		ExpirationEpoch:           r.ExpirationEpoch,
		InactivityActivation:      r.InactivityActivation,
		InactivityActivationEpoch: r.InactivityActivationEpoch,
	}
}

func accountPuts(changes []ledger.AccountChange) []badgerutxo.AccountPut {
	puts := make([]badgerutxo.AccountPut, 0, len(changes))
	for _, c := range changes {
		puts = append(puts, badgerutxo.AccountPut{
			Slot: c.Slot, Row: accountRow(c.Account),
		})
	}
	return puts
}

// ensureAccounts loads the metadata store's accounts into a set from before
// it kept them.
func (s *Set) ensureAccounts(ctx context.Context, ldb ledgerdb.LedgerDB) error {
	loaded, err := s.store.AccountsLoaded()
	if err != nil {
		return fmt.Errorf("utxoset: read the accounts marker: %w", err)
	}
	if loaded {
		return nil
	}
	txn := ldb.Begin(ctx, false)
	defer txn.Release()
	n := 0
	err = s.store.LoadAccounts(func(put func(badgerutxo.AccountRow) error) error {
		return ldb.IterateAccounts(txn, func(a *models.Account) error {
			n++
			row := accountRow(*a)
			return put(row)
		})
	})
	if err != nil {
		return fmt.Errorf("utxoset: load accounts: %w", err)
	}
	s.logger.Info("loaded accounts into the live UTxO set", "accounts", n)
	return nil
}

// ensureAccountInactivityActivation upgrades legacy set account rows with the
// CIP-0163 activation membership and floor. The SQL relation is authoritative
// when retained; a set that activated after it alone held the accounts
// reconstructs the same membership from its rollback state immediately before
// the activation boundary.
func (s *Set) ensureAccountInactivityActivation(
	ctx context.Context,
	ldb ledgerdb.LedgerDB,
) error {
	loaded, err := s.store.AccountInactivityActivationLoaded()
	if err != nil {
		return fmt.Errorf("utxoset: read account inactivity activation marker: %w", err)
	}
	if loaded {
		return nil
	}
	// The activation epoch is loaded before the accounts' membership.
	epoch, ran, err := s.InactivityActivation(nil)
	if err != nil {
		return fmt.Errorf("utxoset: read delegator-inactivity activation: %w", err)
	}
	if !ran {
		return s.store.LoadAccountInactivityActivation(0, 0, nil)
	}
	txn := ldb.Begin(ctx, false)
	defer txn.Release()
	epochs, err := s.Epochs()
	if err != nil {
		return fmt.Errorf("utxoset: read activation epoch: %w", err)
	}
	var boundary uint64
	var foundBoundary bool
	for _, e := range epochs {
		if e.EpochId == epoch {
			boundary, foundBoundary = e.StartSlot, true
			break
		}
	}
	if !foundBoundary {
		return fmt.Errorf("utxoset: activation epoch %d is absent from epoch state", epoch)
	}
	var refs []models.StakeCredentialRef
	members := make(map[string]struct{})
	if err := s.Accounts(func(a *models.Account) error {
		ref := models.NewStakeCredentialRef(a.CredentialTag, a.StakingKey)
		refs = append(refs, ref)
		if a.InactivityActivation {
			members[ref.MapKey()] = struct{}{}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("utxoset: list accounts for activation provenance: %w", err)
	}
	for start := 0; start < len(refs); start += 400 {
		end := min(start+400, len(refs))
		batch, err := ldb.AccountInactivityActivationMembership(ctx, refs[start:end], txn)
		if err != nil {
			return fmt.Errorf("utxoset: read account activation membership: %w", err)
		}
		for key := range batch {
			members[key] = struct{}{}
		}
	}
	if boundary > 0 {
		floor, covered, err := s.JournalFloor()
		if err != nil {
			return fmt.Errorf("utxoset: read journal floor for activation provenance: %w", err)
		}
		if covered && floor.Slot <= boundary-1 {
			for _, ref := range refs {
				a, err := s.AccountAt(ref.Tag, ref.Key, boundary-1)
				if err != nil {
					return fmt.Errorf("utxoset: reconstruct account activation membership: %w", err)
				}
				if a != nil && a.Active {
					members[ref.MapKey()] = struct{}{}
				}
			}
		} else if len(members) == 0 {
			for _, ref := range refs {
				a, err := s.Account(ref.Tag, ref.Key)
				if err != nil {
					return fmt.Errorf("utxoset: inspect account activation provenance: %w", err)
				}
				if a != nil && a.CreatedSlot < boundary && a.ExpirationEpoch != 0 {
					return fmt.Errorf("utxoset: account activation membership is unavailable below journal floor %d", floor.Slot)
				}
			}
		}
	}
	if err := s.store.LoadAccountInactivityActivation(epoch, boundary, members); err != nil {
		return fmt.Errorf("utxoset: load account inactivity activation: %w", err)
	}
	return nil
}

// AccountsLoaded reports whether the set holds every account.
func (s *Set) AccountsLoaded() (bool, error) {
	return s.store.AccountsLoaded()
}

// AccountInactivityActivationLoaded reports whether the set's accounts carry
// the one-time CIP-0163 activation membership and floor.
func (s *Set) AccountInactivityActivationLoaded() (bool, error) {
	return s.store.AccountInactivityActivationLoaded()
}

// Account returns the account of (tag, key), active or not, or nil.
func (s *Set) Account(tag uint8, key []byte) (*models.Account, error) {
	r, ok, err := s.store.Account(tag, key)
	if err != nil || !ok {
		return nil, err
	}
	return accountModel(r), nil
}

// AccountsByCredential reads accounts from one set view.
func (s *Set) AccountsByCredential(
	refs []models.StakeCredentialRef,
) (map[string]*models.Account, error) {
	keys := make([]badgerutxo.AccountRef, len(refs))
	for i, ref := range refs {
		keys[i] = badgerutxo.AccountRef{Tag: ref.Tag, Key: ref.Key}
	}
	accounts := make(map[string]*models.Account, len(refs))
	err := s.store.AccountsByCredential(keys, func(row badgerutxo.AccountRow) error {
		ref := models.NewStakeCredentialRef(row.Tag, row.Key)
		accounts[ref.MapKey()] = accountModel(row)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return accounts, nil
}

// ActiveAccountsByCredential reads active membership from one set view.
func (s *Set) ActiveAccountsByCredential(
	refs []models.StakeCredentialRef,
) (map[string]struct{}, error) {
	keys := make([]badgerutxo.AccountRef, len(refs))
	for i, ref := range refs {
		keys[i] = badgerutxo.AccountRef{Tag: ref.Tag, Key: ref.Key}
	}
	active := make(map[string]struct{}, len(refs))
	err := s.store.ActiveAccountsByCredential(keys, func(ref badgerutxo.AccountRef) error {
		active[models.NewStakeCredentialRef(ref.Tag, ref.Key).MapKey()] = struct{}{}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return active, nil
}

// AccountAt returns the account of (tag, key) as a rollback to slot would
// leave it, or nil.
func (s *Set) AccountAt(tag uint8, key []byte, slot uint64) (*models.Account, error) {
	r, ok, err := s.store.AccountAt(tag, key, slot)
	if err != nil || !ok {
		return nil, err
	}
	return accountModel(r), nil
}

// AccountsAt calls fn with every account, active or not, as a rollback to
// slot would leave it, in no particular order.
func (s *Set) AccountsAt(slot uint64, fn func(*models.Account) error) error {
	return s.store.AccountsAt(slot, func(r badgerutxo.AccountRow) error {
		return fn(accountModel(r))
	})
}

// Accounts calls fn with every account the set holds.
func (s *Set) Accounts(fn func(*models.Account) error) error {
	return s.store.Accounts(func(r badgerutxo.AccountRow) error {
		return fn(accountModel(r))
	})
}

// RangeRowsVisited returns how many rows and journal entries the set's
// ranged reads have stepped over.
func (s *Set) RangeRowsVisited() uint64 {
	return s.store.RangeRowsVisited()
}

// JournalEntriesVisited returns how many state journal entries the set's
// reads as of a past slot have stepped over.
func (s *Set) JournalEntriesVisited() uint64 {
	return s.store.JournalEntriesVisited()
}

func rewardRecord(r ledger.RewardRecord) badgerutxo.RewardRecord {
	return badgerutxo.RewardRecord{
		Slot: r.Slot, Withdrawal: r.Withdrawal, Source: r.Source,
		Tag: r.Ref.Tag, Key: r.Ref.Key, Amount: r.Amount,
		PostSnapshot: r.PostSnapshot,
	}
}

func rewardRecords(rs []ledger.RewardRecord) []badgerutxo.RewardRecord {
	out := make([]badgerutxo.RewardRecord, 0, len(rs))
	for _, r := range rs {
		out = append(out, rewardRecord(r))
	}
	return out
}

// HasRewardRecord reports whether the set applied r.
func (s *Set) HasRewardRecord(r ledger.RewardRecord) (bool, error) {
	return s.store.HasRewardRecord(rewardRecord(r))
}

// WithdrawnAt returns the lovelace withdrawn at slot per credential, and
// false when a withdrawal at slot was recorded without its amount.
func (s *Set) WithdrawnAt(slot uint64) (map[string]uint64, bool, error) {
	return s.store.WithdrawnAt(slot)
}

// AccountsByPool returns the active accounts delegating to pool.
func (s *Set) AccountsByPool(pool []byte) ([]models.StakeCredentialRef, error) {
	var refs []models.StakeCredentialRef
	err := s.store.AccountsByPool(pool, func(r badgerutxo.AccountRow) error {
		refs = append(refs, models.NewStakeCredentialRef(r.Tag, r.Key))
		return nil
	})
	return refs, err
}

// ActiveAccountRefs returns the credentials of every active account.
func (s *Set) ActiveAccountRefs() ([]models.StakeCredentialRef, error) {
	var refs []models.StakeCredentialRef
	err := s.store.Accounts(func(r badgerutxo.AccountRow) error {
		if r.Active {
			refs = append(refs, models.NewStakeCredentialRef(r.Tag, r.Key))
		}
		return nil
	})
	return refs, err
}

// AccountsByDrep returns the active accounts delegating to the DRep of typ
// and drep.
func (s *Set) AccountsByDrep(typ uint64, drep []byte) ([]models.StakeCredentialRef, error) {
	var refs []models.StakeCredentialRef
	err := s.store.AccountsByDrep(uint8(typ), drep, func(r badgerutxo.AccountRow) error { //nolint:gosec // a DRep type code
		refs = append(refs, models.NewStakeCredentialRef(r.Tag, r.Key))
		return nil
	})
	return refs, err
}

// AccountsByDreps returns the active accounts delegating to any of dreps,
// each listed once.
func (s *Set) AccountsByDreps(
	dreps []models.StakeCredentialRef,
) ([]models.StakeCredentialRef, error) {
	var refs []models.StakeCredentialRef
	seen := make(map[string]struct{})
	keys := make([]badgerutxo.AccountRef, 0, len(dreps))
	for _, drep := range dreps {
		keys = append(keys, badgerutxo.AccountRef{Tag: drep.Tag, Key: drep.Key})
	}
	err := s.store.AccountRefsByDreps(keys, func(r badgerutxo.AccountRef) error {
		ref := models.NewStakeCredentialRef(r.Tag, r.Key)
		if _, ok := seen[ref.MapKey()]; !ok {
			seen[ref.MapKey()] = struct{}{}
			refs = append(refs, ref)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return refs, nil
}

// AccountsWithDrep returns every account, active or not, that names a DRep.
func (s *Set) AccountsWithDrep() ([]models.StakeCredentialRef, error) {
	var refs []models.StakeCredentialRef
	err := s.store.Accounts(func(r badgerutxo.AccountRow) error {
		if len(r.Drep) > 0 {
			refs = append(refs, models.NewStakeCredentialRef(r.Tag, r.Key))
		}
		return nil
	})
	return refs, err
}

// ensureRewardRecords loads the metadata store's reward journal into a set
// that has not held it. A ledger database with no metadata store holds none,
// and the set then holds no records to load.
func (s *Set) ensureRewardRecords(
	ctx context.Context,
	ldb ledgerdb.LedgerDB,
) error {
	loaded, err := s.store.RewardRecordsLoaded()
	if err != nil {
		return fmt.Errorf("utxoset: read the reward record marker: %w", err)
	}
	if loaded {
		return nil
	}
	r, ok := ldb.(ledgerdb.RewardJournalReader)
	if !ok {
		return nil
	}
	n := 0
	err = s.store.LoadRewardRecords(func(put func(badgerutxo.RewardRecord) error) error {
		txn := ldb.Begin(ctx, false)
		defer txn.Release()
		err := r.EachRewardJournalRow(txn, func(row ledgerdb.RewardJournalRow) error {
			n++
			return put(badgerutxo.RewardRecord{
				Slot: row.Slot, Withdrawal: row.Withdrawal, Source: row.TxHash,
				Tag: row.CredentialTag, Key: row.StakingKey, Amount: row.Amount,
				PostSnapshot: row.PostSnapshot,
			})
		})
		if errors.Is(err, database.ErrNoMetadataStore) {
			return nil
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("utxoset: load reward records: %w", err)
	}
	s.logger.Info("loaded reward records into the live UTxO set", "records", n)
	return nil
}

// DRepPower returns the voting power of the DRep of typ and credential drep
// and how many active accounts delegate to it, as the set's applied state
// holds them. ok is false when the set keeps no maintained power, and the
// caller must sum it from the accounts.
func (s *Set) DRepPower(
	typ uint64,
	drep []byte,
) (power, count uint64, ok bool, err error) {
	if typ > 0xff {
		return 0, 0, false, nil
	}
	return s.store.DRepPower(uint8(typ), drep)
}

type drepPowerView struct{ v *badgerutxo.DRepPowerView }

func (d drepPowerView) Rounds() ([]uint64, error) { return d.v.Rounds() }

func (d drepPowerView) Power(
	typ uint64,
	drep []byte,
	extra []uint64,
	expiryEpoch uint64,
) (power, count uint64, err error) {
	if typ > 0xff {
		return 0, 0, nil
	}
	return d.v.Power(uint8(typ), drep, extra, expiryEpoch)
}

func (d drepPowerView) Contribution(
	tag uint8,
	key []byte,
) (ledger.DRepContribution, bool, error) {
	c, ok, err := d.v.Contribution(tag, key)
	if err != nil || !ok {
		return ledger.DRepContribution{}, false, err
	}
	out := ledger.DRepContribution{
		Type: uint64(c.Type), DRep: c.DRep, Stake: c.Stake,
		Expiration: c.Expiration,
	}
	for _, o := range c.Outputs {
		out.Outputs = append(out.Outputs, ledger.EpochAmount{Epoch: o.Epoch, Amount: o.Amount})
	}
	return out, true, nil
}

// ViewDRepPower runs fn over the maintained DRep power as one read
// transaction sees it. ok is false when the set keeps none.
func (s *Set) ViewDRepPower(fn func(ledger.DRepPowerView) error) (bool, error) {
	return s.store.ViewDRepPower(func(v *badgerutxo.DRepPowerView) error {
		return fn(drepPowerView{v})
	})
}
