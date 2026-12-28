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
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// The epoch-boundary stake capture of the LedgerDB set reads the per-pool
// stake the set maintains, corrected for the changes the transaction has
// staged, and the stake inputs of the credentials that changed since the
// previous capture, instead of every credential. stagingLedgerDB implements
// ledgerdb.RewardStakeCapture on those reads; a capture it cannot begin from
// a usable base reads every credential.

// StakeCaptureRecord names the stored stake input set the set's dirty
// credentials are measured against.
type StakeCaptureRecord struct {
	Epoch       uint64
	BaseEpoch   uint64
	HasBase     bool
	Valid       bool
	RollbackSeq uint64
	Cutoff      uint64
	Owners      []models.StakeCredentialRef
	// ExpiryEpoch is the CIP-0163 gate epoch the capture read under, zero
	// for off.
	ExpiryEpoch uint64
}

// StakeCaptureReader serves the rows a stake capture reads from a set that
// maintains them.
type StakeCaptureReader interface {
	// ViewStakeCapture runs fn over the maintained rows as one read sees
	// them. ok is false, and fn is not called, when the set keeps none.
	ViewStakeCapture(fn func(StakeCaptureView) error) (ok bool, err error)
	// InvalidateStakeCapture drops the maintained rows, which a reader found
	// to disagree with each other, and has the set build them again when it
	// next opens. Until then it keeps none.
	InvalidateStakeCapture() error
}

// StakeCaptureView reads the maintained pool stake and capture state from
// one read.
type StakeCaptureView interface {
	// Pools returns the stake of every pool with a delegating account that
	// the CIP-0163 gate at expiryEpoch (zero for off) counts: UTxO stake and
	// reward balance, not unfolded reward credits.
	Pools(expiryEpoch uint64) ([]models.RewardPoolLiveStake, error)
	// Contribution returns the pool the credential's account delegates to,
	// the stake the pool rows hold for it and the account's expiration
	// epoch; ok is false when it adds to no pool.
	Contribution(tag uint8, key []byte) (pool []byte, stake, expiration uint64, ok bool, err error)
	// AccountsExpiringBetween returns the accounts delegating to a pool whose
	// expiration epoch is at least lo and below hi.
	AccountsExpiringBetween(lo, hi uint64) ([]models.StakeCredentialRef, error)
	// Record returns the capture record; ok is false when there is none.
	Record() (StakeCaptureRecord, bool, error)
	// RollbackSeq returns the set's rollback counter.
	RollbackSeq() (uint64, error)
	// Dirty returns the credentials marked at or above the record's cutoff.
	Dirty(cutoff uint64) ([]models.StakeCredentialRef, error)
	// StakeMarks returns, by epoch, whether the epoch's stake inputs are held
	// as spans.
	StakeMarks() (map[uint64]bool, error)
	// HasStakeRows reports whether the set holds full stake rows of epoch.
	HasStakeRows(epoch uint64) (bool, error)
	// OpenInputs returns the open stake input of each of refs that has one.
	OpenInputs(refs []models.StakeCredentialRef) ([]*models.RewardStakeInput, error)
}

var _ ledgerdb.RewardStakeCapture = stagingLedgerDB{}

// errDerivedStakeRows reports maintained rows that disagree with each other.
// They are derived from the accounts and stake sums, so the capture reads
// every credential instead of failing.
var errDerivedStakeRows = errors.New("derived pool stake rows disagree")

var errNoStakeCapture = errors.New("the set keeps no stake capture")

// ErrStakeCaptureUnusable reports a delta write whose capture did not begin
// from a usable base.
var ErrStakeCaptureUnusable = errors.New("stake capture has no usable base")

// captureSource returns the live stake source and the set's capture reader,
// or false when the set cannot serve a capture.
func (s stagingLedgerDB) captureSource(
	txn ledgerdb.Txn,
) (liveStakeSource, StakeCaptureReader, bool) {
	if s.ls.accountServing(txn) == nil {
		return liveStakeSource{}, nil, false
	}
	src, ok := s.ls.liveStakeSource(txn)
	if !ok {
		return liveStakeSource{}, nil, false
	}
	reader, ok := s.ls.readSet(txn).(StakeCaptureReader)
	if !ok {
		return liveStakeSource{}, nil, false
	}
	return src, reader, true
}

// BeginRewardStakeCapture starts the capture of epoch under the CIP-0163
// gate expiryEpoch (zero for off). It returns nil, and the capture reads every
// credential, unless the set holds a valid base measured against the stored
// set just below epoch.
func (s stagingLedgerDB) BeginRewardStakeCapture(
	epoch uint64,
	expiryEpoch uint64,
	txn ledgerdb.Txn,
) (*models.RewardStakeCaptureBase, error) {
	src, reader, ok := s.captureSource(txn)
	if !ok {
		return nil, nil
	}
	var (
		base *models.RewardStakeCaptureBase
		rec  StakeCaptureRecord
		kept bool
	)
	// A batch applying between the staged reads and the set's view would be
	// counted twice or not at all, so the read repeats when one begins.
	stable := false
	for range 4 {
		s.ls.utxoSetApplyMu.RLock()
		applies := s.ls.utxoSetApplies.Load()
		s.ls.utxoSetApplyMu.RUnlock()
		base, rec = nil, StakeCaptureRecord{}
		var err error
		kept, err = reader.ViewStakeCapture(func(v StakeCaptureView) error {
			var err error
			base, rec, err = src.captureBase(v, epoch, expiryEpoch)
			return err
		})
		if errors.Is(err, errDerivedStakeRows) {
			s.ls.config.Logger.Warn(
				"maintained pool stake disagrees with itself; reading every "+
					"credential and rebuilding it on the next open",
				"component", "ledger",
				"epoch", epoch,
				"error", err,
			)
			return nil, reader.InvalidateStakeCapture()
		}
		if err != nil {
			return nil, err
		}
		if !kept {
			return nil, nil
		}
		if s.ls.utxoSetApplies.Load() == applies {
			stable = true
			break
		}
	}
	if !stable {
		base = nil
	}
	change := &StakeCaptureChange{Begin: true, ExpiryEpoch: expiryEpoch}
	if base != nil {
		change.HasBase = true
		change.BaseEpoch = base.BaseEpoch
		change.BaseOwners = rec.Owners
	}
	s.stageRewardInput(txn, RewardInputChange{
		Kind: RewardInputCapture, Epoch: epoch, Capture: change,
	})
	return base, nil
}

type captureAggregate struct{ stake, delegators, funded int64 }

// captureBase reads what a capture of epoch under the CIP-0163 gate
// expiryEpoch reads in place of every credential, or nil when it must read
// every credential, along with the record it measured against. The pool
// totals and the staged correction leave out the accounts the gate does, and
// the accounts whose expiration lies between the record's gate and this one
// are read again: the gate passing them changes their input with no write.
func (src liveStakeSource) captureBase(
	v StakeCaptureView,
	epoch uint64,
	expiryEpoch uint64,
) (*models.RewardStakeCaptureBase, StakeCaptureRecord, error) {
	rec, hasRec, err := v.Record()
	if err != nil || !hasRec {
		return nil, rec, err
	}
	if !rec.Valid || rec.Epoch >= epoch {
		return nil, rec, nil
	}
	seq, err := v.RollbackSeq()
	if err != nil || seq != rec.RollbackSeq {
		return nil, rec, err
	}
	src.ls.utxoSetApplyMu.RLock()
	staged := src.ls.rewardInputsStagedOps(src.txn)
	src.ls.utxoSetApplyMu.RUnlock()
	if staged.ceiling != nil {
		return nil, rec, nil
	}
	for _, c := range staged.changes {
		replaced := c.Kind == RewardInputStakes ||
			c.Kind == RewardInputStakeDelta ||
			c.Kind == RewardInputReplace || c.Kind == RewardInputCapture
		if replaced || (c.Kind == RewardInputPrune && c.PruneBelow > rec.Epoch) {
			return nil, rec, nil
		}
	}
	marks, err := v.StakeMarks()
	if err != nil {
		return nil, rec, err
	}
	if live, ok := marks[rec.Epoch]; !ok || !live {
		return nil, rec, nil
	}
	for e := range marks {
		if e > rec.Epoch {
			return nil, rec, nil
		}
	}
	if has, err := v.HasStakeRows(epoch); err != nil || has {
		return nil, rec, err
	}

	pools, err := v.Pools(expiryEpoch)
	if err != nil {
		return nil, rec, err
	}
	aggregates := make(map[string]*captureAggregate, len(pools))
	for _, p := range pools {
		if p.Stake > math.MaxInt64 {
			return nil, rec, fmt.Errorf(
				"%w: pool %x stake overflow", errDerivedStakeRows, p.PoolKeyHash,
			)
		}
		aggregates[string(p.PoolKeyHash)] = &captureAggregate{
			stake: int64(p.Stake), //nolint:gosec // checked above
			//nolint:gosec // counts
			delegators: int64(p.Delegators),
			funded:     int64(p.Funded), //nolint:gosec // counts
		}
	}
	move := func(pool []byte, stake uint64, sign int64) error {
		if stake > math.MaxInt64 {
			return fmt.Errorf(
				"%w: pool %x stake overflow", errDerivedStakeRows, pool,
			)
		}
		a := aggregates[string(pool)]
		if a == nil {
			a = &captureAggregate{}
			aggregates[string(pool)] = a
		}
		a.stake += sign * int64(stake)
		a.delegators += sign
		if stake > 0 {
			a.funded += sign
		}
		return nil
	}

	// What the staged batches changed is not in the set's rows yet: take each
	// touched credential's contribution out as the rows hold it and put it
	// back as the transaction sees it.
	src.ls.utxoSetApplyMu.RLock()
	creds, _, usable := src.ls.stagedPowerInputs(src.txn)
	src.ls.utxoSetApplyMu.RUnlock()
	if !usable {
		return nil, rec, nil
	}
	dirty := make(map[string]models.StakeCredentialRef)
	add := func(ref models.StakeCredentialRef) {
		dirty[ref.MapKey()] = ref
	}
	for _, ref := range creds {
		add(ref)
		pool, stake, exp, ok, err := v.Contribution(ref.Tag, ref.Key)
		if err != nil {
			return nil, rec, err
		}
		if ok && (expiryEpoch == 0 || exp == 0 || exp >= expiryEpoch) {
			if err := move(pool, stake, -1); err != nil {
				return nil, rec, err
			}
		}
		a, err := src.ls.accountView(src.ar, src.txn, ref.Tag, ref.Key)
		if err != nil {
			return nil, rec, err
		}
		if a == nil || !a.Active || len(a.Pool) == 0 ||
			!expiryAllows(a, expiryEpoch) {
			continue
		}
		utxo, err := src.ls.utxoStakeSeenBy(
			src.ur, src.txn, CredentialStakeKey(ref.Tag, ref.Key),
		)
		if err != nil {
			return nil, rec, err
		}
		if err := move(a.Pool, utxo+uint64(a.Reward), 1); err != nil {
			return nil, rec, err
		}
	}

	base := &models.RewardStakeCaptureBase{BaseEpoch: rec.Epoch}
	pending, err := src.pendingCreditRefs()
	if err != nil {
		return nil, rec, err
	}
	for _, ref := range pending {
		credit, err := src.ls.pendingRewardCreditView(
			src.rr, src.txn, ref.Tag, ref.Key,
		)
		if err != nil {
			return nil, rec, err
		}
		if credit == 0 {
			continue
		}
		add(ref)
		a, err := src.ls.accountView(src.ar, src.txn, ref.Tag, ref.Key)
		if err != nil {
			return nil, rec, err
		}
		if a == nil || !a.Active || len(a.Pool) == 0 ||
			!expiryAllows(a, expiryEpoch) {
			continue
		}
		utxo, err := src.ls.utxoStakeSeenBy(
			src.ur, src.txn, CredentialStakeKey(ref.Tag, ref.Key),
		)
		if err != nil {
			return nil, rec, err
		}
		entry := aggregates[string(a.Pool)]
		if entry == nil {
			return nil, rec, fmt.Errorf(
				"%w: pool stake has no row for pool %x",
				errDerivedStakeRows, a.Pool,
			)
		}
		if credit > math.MaxInt64 {
			return nil, rec, fmt.Errorf(
				"stake overflow for credential %d:%x", ref.Tag, ref.Key,
			)
		}
		entry.stake += int64(credit)
		if utxo+uint64(a.Reward) == 0 {
			entry.funded++
		}
	}
	for pool, a := range aggregates {
		if a.delegators == 0 && a.stake == 0 && a.funded == 0 {
			continue
		}
		if a.stake < 0 || a.delegators <= 0 || a.funded < 0 ||
			a.funded > a.delegators {
			return nil, rec, fmt.Errorf(
				"%w: pool %x stake %d, delegators %d, funded %d out of range",
				errDerivedStakeRows, pool, a.stake, a.delegators, a.funded,
			)
		}
		base.Pools = append(base.Pools, models.RewardPoolLiveStake{
			PoolKeyHash: []byte(pool),
			Stake:       uint64(a.stake),
			Delegators:  uint64(a.delegators),
			Funded:      uint64(a.funded),
		})
	}
	changed, err := v.Dirty(rec.Cutoff)
	if err != nil {
		return nil, rec, err
	}
	for _, ref := range changed {
		add(ref)
	}
	for _, ref := range rec.Owners {
		add(ref)
	}
	if lo, hi := max(1, min(rec.ExpiryEpoch, expiryEpoch)),
		max(1, max(rec.ExpiryEpoch, expiryEpoch)); lo < hi {
		moved, err := v.AccountsExpiringBetween(lo, hi)
		if err != nil {
			return nil, rec, err
		}
		for _, ref := range moved {
			add(ref)
		}
	}
	base.Dirty = make([]models.StakeCredentialRef, 0, len(dirty))
	for _, ref := range dirty {
		base.Dirty = append(base.Dirty, ref)
	}
	return base, rec, nil
}

// pendingCreditRefs lists the credentials with an output row in a credited
// round, as txn sees the set; a caller confirms each has a pending credit.
func (src liveStakeSource) pendingCreditRefs() ([]models.StakeCredentialRef, error) {
	if src.rr == nil {
		return nil, nil
	}
	rounds, err := src.ls.rewardRoundsView(src.rr, src.txn)
	if err != nil {
		return nil, err
	}
	src.ls.utxoSetApplyMu.RLock()
	staged := src.ls.rewardStagedOps(src.txn)
	src.ls.utxoSetApplyMu.RUnlock()
	var refs []models.StakeCredentialRef
	seen := make(map[string]struct{})
	add := func(tag uint8, key []byte) {
		ref := models.NewStakeCredentialRef(tag, key)
		mapKey := ref.MapKey()
		if _, ok := seen[mapKey]; ok {
			return
		}
		seen[mapKey] = struct{}{}
		refs = append(refs, models.NewStakeCredentialRef(tag, bytes.Clone(key)))
	}
	for _, round := range rounds {
		var err error
		if scanner, ok := src.rr.(interface {
			ForEachEpochRewardCredential(uint64, *uint64, func(uint8, []byte) error) error
		}); ok {
			err = scanner.ForEachEpochRewardCredential(
				round.SnapshotEpoch, staged.ceiling,
				func(tag uint8, key []byte) error {
					add(tag, key)
					return nil
				},
			)
		} else {
			var outputs []RewardOutputRef
			outputs, err = src.rr.EpochRewardOutputs(
				round.SnapshotEpoch, math.MaxInt, staged.ceiling,
			)
			if err == nil {
				for _, o := range outputs {
					add(o.Tag, o.Key)
				}
			}
		}
		if err != nil {
			return nil, err
		}
		for _, c := range staged.outputs {
			if c.Kind == RewardOutputPut &&
				c.Output.Epoch == round.SnapshotEpoch {
				add(c.Output.CredentialTag, c.Output.StakingKey)
			}
		}
	}
	return refs, nil
}

// GetLiveStakeInputsForCredentials returns the live stake input of each of
// refs that is registered and delegated and that the CIP-0163 gate
// expiryEpoch (zero for off) counts.
func (s stagingLedgerDB) GetLiveStakeInputsForCredentials(
	refs []models.StakeCredentialRef,
	expiryEpoch uint64,
	txn ledgerdb.Txn,
) ([]*models.RewardStakeInput, error) {
	src, err := s.liveStakeServed(txn)
	if err != nil {
		return nil, err
	}
	out := make([]*models.RewardStakeInput, 0, len(refs))
	for _, ref := range refs {
		a, err := s.ls.accountView(src.ar, txn, ref.Tag, ref.Key)
		if err != nil {
			return nil, err
		}
		if a == nil || !a.Active || len(a.Pool) == 0 ||
			!expiryAllows(a, expiryEpoch) {
			continue
		}
		_, total, err := src.stake(a)
		if err != nil {
			return nil, err
		}
		out = append(out, &models.RewardStakeInput{
			PoolKeyHash:   bytes.Clone(a.Pool),
			StakingKey:    bytes.Clone(a.StakingKey),
			CredentialTag: a.CredentialTag,
			Stake:         types.Uint64(total),
			Registered:    true,
		})
	}
	return out, nil
}

// GetLivePoolDelegators returns the active accounts delegating to one of
// pools.
func (s stagingLedgerDB) GetLivePoolDelegators(
	pools [][]byte,
	txn ledgerdb.Txn,
) ([]models.StakeCredentialRef, error) {
	src, err := s.liveStakeServed(txn)
	if err != nil {
		return nil, err
	}
	var out []models.StakeCredentialRef
	seen := make(map[string]struct{})
	for _, pool := range pools {
		if len(pool) == 0 {
			continue
		}
		err := src.eachPoolDelegator(pool, func(a *models.Account) error {
			ref := models.NewStakeCredentialRef(
				a.CredentialTag, bytes.Clone(a.StakingKey),
			)
			if _, ok := seen[ref.MapKey()]; !ok {
				seen[ref.MapKey()] = struct{}{}
				out = append(out, ref)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// GetOpenRewardStakeInputs returns the stored stake inputs of refs in the
// latest stored set.
func (s stagingLedgerDB) GetOpenRewardStakeInputs(
	refs []models.StakeCredentialRef,
	txn ledgerdb.Txn,
) ([]*models.RewardStakeInput, error) {
	_, reader, ok := s.captureSource(txn)
	if !ok {
		return nil, errNoStakeCapture
	}
	var out []*models.RewardStakeInput
	kept, err := reader.ViewStakeCapture(func(v StakeCaptureView) error {
		var err error
		out, err = v.OpenInputs(refs)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !kept {
		return nil, errNoStakeCapture
	}
	return out, nil
}

// stagedCaptureBegin returns the begin of epoch's capture that txn has
// staged.
func (s stagingLedgerDB) stagedCaptureBegin(
	txn ledgerdb.Txn,
	epoch uint64,
) (*StakeCaptureChange, bool) {
	s.ls.utxoSetApplyMu.RLock()
	staged := s.ls.rewardInputsStagedOps(txn)
	s.ls.utxoSetApplyMu.RUnlock()
	for _, c := range slices.Backward(staged.changes) {
		if c.Kind == RewardInputCapture && c.Capture.Begin && c.Epoch == epoch {
			return c.Capture, true
		}
	}
	return nil, false
}

// SaveRewardStakeInputDelta stages the stake set of epoch as the stored set of
// the capture's base with each of candidates set to its row in inputs, or
// removed when inputs has none, and the spans of excludedPools closed.
func (s stagingLedgerDB) SaveRewardStakeInputDelta(
	epoch uint64,
	capturedSlot uint64,
	boundarySlot uint64,
	inputs []*models.RewardStakeInput,
	candidates []models.StakeCredentialRef,
	excludedPools [][]byte,
	txn ledgerdb.Txn,
) error {
	begin, ok := s.stagedCaptureBegin(txn, epoch)
	if !ok || !begin.HasBase {
		return ErrStakeCaptureUnusable
	}
	for _, in := range inputs {
		if in.Epoch != epoch {
			return fmt.Errorf(
				"stake input of epoch %d in the set of epoch %d", in.Epoch, epoch,
			)
		}
	}
	s.stageRewardInput(txn, RewardInputChange{
		Kind: RewardInputStakeDelta, Epoch: epoch, BaseEpoch: begin.BaseEpoch,
		Stakes: inputs, Candidates: candidates, ExcludedPools: excludedPools,
		CapturedSlot: capturedSlot, BoundarySlot: boundarySlot,
	})
	return nil
}

// FinalizeRewardStakeCapture stages the end of the capture of epoch: its
// stored set becomes the base of the next capture when valid and the set
// holds one for it.
func (s stagingLedgerDB) FinalizeRewardStakeCapture(
	epoch uint64,
	valid bool,
	sticky []models.StakeCredentialRef,
	txn ledgerdb.Txn,
) error {
	if _, _, ok := s.captureSource(txn); !ok {
		return nil
	}
	s.ls.utxoSetApplyMu.RLock()
	staged := s.ls.rewardInputsStagedOps(txn)
	s.ls.utxoSetApplyMu.RUnlock()
	var begin *StakeCaptureChange
	owners := make(map[string]models.StakeCredentialRef)
	stored := false
	for _, c := range staged.changes {
		switch {
		case c.Kind == RewardInputCapture && c.Capture.Begin && c.Epoch == epoch:
			begin = c.Capture
		case c.Kind == RewardInputStakeDelta && c.Epoch == epoch:
			stored = true
			clear(owners)
			if begin != nil {
				for _, ref := range begin.BaseOwners {
					owners[ref.MapKey()] = ref
				}
			}
			for _, ref := range c.Candidates {
				delete(owners, ref.MapKey())
			}
			for _, in := range c.Stakes {
				if in.Owner {
					ref := models.NewStakeCredentialRef(
						in.CredentialTag, bytes.Clone(in.StakingKey),
					)
					owners[ref.MapKey()] = ref
				}
			}
		case c.Kind == RewardInputStakes && c.Epoch == epoch && c.Complete:
			stored = true
			clear(owners)
			for _, in := range c.Stakes {
				if in.Owner {
					ref := models.NewStakeCredentialRef(
						in.CredentialTag, bytes.Clone(in.StakingKey),
					)
					owners[ref.MapKey()] = ref
				}
			}
		}
	}
	finish := &StakeCaptureChange{
		Valid:  valid && stored,
		Sticky: slices.Clone(sticky),
	}
	for _, ref := range owners {
		finish.Owners = append(finish.Owners, ref)
	}
	s.stageRewardInput(txn, RewardInputChange{
		Kind: RewardInputCapture, Epoch: epoch, Capture: finish,
	})
	return nil
}
