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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger"
)

// The only snapshot type reward calculation reads.
const rewardSnapshotMark = "mark"

var errRewardInputRow = errors.New("utxoset: malformed reward input row")

// rewardCursor reads a row's fields in order.
type rewardCursor struct {
	b   []byte
	bad bool
}

func (c *rewardCursor) take(n int) []byte {
	if n < 0 || len(c.b) < n {
		c.bad = true
		return make([]byte, n&0xffff)
	}
	out := c.b[:n]
	c.b = c.b[n:]
	return out
}

func (c *rewardCursor) u8() byte { return c.take(1)[0] }

func (c *rewardCursor) u64() uint64 {
	return binary.BigEndian.Uint64(c.take(8))
}

// bytes reads a 4-byte length and that many bytes.
func (c *rewardCursor) bytes() []byte {
	n := int(binary.BigEndian.Uint32(c.take(4)))
	return slices.Clone(c.take(n))
}

func (c *rewardCursor) err() error {
	if c.bad || len(c.b) != 0 {
		return errRewardInputRow
	}
	return nil
}

func appendU64(
	b []byte,
	v uint64,
) []byte {
	return binary.BigEndian.AppendUint64(b, v)
}

func appendBytes(b, v []byte) []byte {
	n := uint32(len(v)) //nolint:gosec // a row field is far below 4 GiB
	b = binary.BigEndian.AppendUint32(b, n)
	return append(b, v...)
}

func flag(b bool, bit byte) byte {
	if b {
		return bit
	}
	return 0
}

const (
	stakeOwner      byte = 1
	stakeRegistered byte = 2
)

func encodeRewardStake(s *models.RewardStakeInput) []byte {
	v := make([]byte, 0, 25)
	v = appendU64(v, uint64(s.Stake))
	v = append(v, flag(s.Owner, stakeOwner)|flag(s.Registered, stakeRegistered))
	v = appendU64(v, s.CapturedSlot)
	return appendU64(v, s.BoundarySlot)
}

func decodeRewardStake(k, v []byte) (*models.RewardStakeInput, error) {
	epoch, pool, tag, cred, err := badgerutxo.DecodeRewardStakeInputKey(k)
	if err != nil {
		return nil, err
	}
	c := rewardCursor{b: v}
	out := &models.RewardStakeInput{
		PoolKeyHash:   slices.Clone(pool),
		StakingKey:    slices.Clone(cred),
		Epoch:         epoch,
		CredentialTag: tag,
	}
	out.Stake = types.Uint64(c.u64())
	f := c.u8()
	out.Owner, out.Registered = f&stakeOwner != 0, f&stakeRegistered != 0
	out.CapturedSlot, out.BoundarySlot = c.u64(), c.u64()
	return out, c.err()
}

const (
	poolMargin byte = 1 << iota
	poolBlocks
	poolTotal
	poolAccount
)

func encodeRewardPool(p *models.RewardPoolInput) []byte {
	var margin []byte
	hasMargin := p.Margin != nil && p.Margin.Rat != nil
	if hasMargin {
		margin = []byte(p.Margin.String())
	}
	v := []byte{
		flag(
			hasMargin,
			poolMargin,
		) | flag(
			p.BlocksProduced != nil,
			poolBlocks,
		) |
			flag(
				p.TotalBlocksInEpoch != nil,
				poolTotal,
			) |
			flag(
				p.RewardAccount != nil,
				poolAccount,
			),
		p.RewardAccountCredentialTag,
	}
	for _, n := range []uint64{
		uint64(p.Pledge), uint64(p.DelegatedStake), uint64(p.OwnerStake),
		uint64(p.Cost), p.DelegatorCount, p.CapturedSlot, p.BoundarySlot,
	} {
		v = appendU64(v, n)
	}
	if p.BlocksProduced != nil {
		v = appendU64(v, *p.BlocksProduced)
	}
	if p.TotalBlocksInEpoch != nil {
		v = appendU64(v, *p.TotalBlocksInEpoch)
	}
	v = appendBytes(v, margin)
	return appendBytes(v, p.RewardAccount)
}

func decodeRewardPool(k, v []byte) (*models.RewardPoolInput, error) {
	epoch, pool, err := badgerutxo.DecodeRewardPoolInputKey(k)
	if err != nil {
		return nil, err
	}
	c := rewardCursor{b: v}
	f, tag := c.u8(), c.u8()
	out := &models.RewardPoolInput{
		PoolKeyHash: slices.Clone(pool), Epoch: epoch,
		RewardAccountCredentialTag: tag,
	}
	out.Pledge = types.Uint64(c.u64())
	out.DelegatedStake = types.Uint64(c.u64())
	out.OwnerStake = types.Uint64(c.u64())
	out.Cost = types.Uint64(c.u64())
	out.DelegatorCount = c.u64()
	out.CapturedSlot, out.BoundarySlot = c.u64(), c.u64()
	if f&poolBlocks != 0 {
		n := c.u64()
		out.BlocksProduced = &n
	}
	if f&poolTotal != 0 {
		n := c.u64()
		out.TotalBlocksInEpoch = &n
	}
	margin, account := c.bytes(), c.bytes()
	if f&poolMargin != 0 {
		r, ok := new(big.Rat).SetString(string(margin))
		if !ok {
			return nil, errRewardInputRow
		}
		out.Margin = &types.Rat{Rat: r}
	}
	if f&poolAccount != 0 {
		out.RewardAccount = account
	}
	return out, c.err()
}

const (
	snapshotExcluded byte = 1 << iota
	snapshotAuthoritative
	snapshotNonce
)

func encodeRewardSnapshot(s *models.RewardSnapshot) []byte {
	v := []byte{
		flag(s.ExcludedActiveStake != nil, snapshotExcluded) |
			flag(s.Authoritative, snapshotAuthoritative) |
			flag(s.EpochNonce != nil, snapshotNonce),
	}
	var excluded uint64
	if s.ExcludedActiveStake != nil {
		excluded = uint64(*s.ExcludedActiveStake)
	}
	for _, n := range []uint64{
		uint64(s.TotalActiveStake), excluded, s.TotalPoolCount,
		s.TotalDelegators, s.CapturedSlot, s.BoundarySlot,
		uint64(s.ProtocolVersion), uint64(s.CalculationVersion),
	} {
		v = appendU64(v, n)
	}
	return appendBytes(v, s.EpochNonce)
}

func decodeRewardSnapshot(k, v []byte) (*models.RewardSnapshot, error) {
	epoch, _, typ, err := badgerutxo.DecodeRewardSnapshotKey(k)
	if err != nil {
		return nil, err
	}
	c := rewardCursor{b: v}
	f := c.u8()
	out := &models.RewardSnapshot{Epoch: epoch, SnapshotType: typ}
	out.TotalActiveStake = types.Uint64(c.u64())
	excluded := c.u64()
	if f&snapshotExcluded != 0 {
		e := types.Uint64(excluded)
		out.ExcludedActiveStake = &e
	}
	out.TotalPoolCount, out.TotalDelegators = c.u64(), c.u64()
	out.CapturedSlot, out.BoundarySlot = c.u64(), c.u64()
	out.ProtocolVersion = uint(
		c.u64(),
	) //nolint:gosec // a protocol version fits
	out.CalculationVersion = uint(c.u64())
	out.Authoritative = f&snapshotAuthoritative != 0
	nonce := c.bytes()
	if f&snapshotNonce != 0 {
		out.EpochNonce = nonce
	}
	return out, c.err()
}

func encodeRewardPots(p *models.RewardAdaPots) []byte {
	v := []byte{flag(p.ImportedEpochFees != nil, 1)}
	var imported uint64
	if p.ImportedEpochFees != nil {
		imported = uint64(*p.ImportedEpochFees)
	}
	for _, n := range []uint64{
		uint64(p.Treasury), uint64(p.Reserves), uint64(p.Fees),
		uint64(p.Rewards), p.CapturedSlot, imported,
	} {
		v = appendU64(v, n)
	}
	return v
}

func decodeRewardPots(k, v []byte) (*models.RewardAdaPots, error) {
	epoch, err := badgerutxo.DecodeRewardPotsKey(k)
	if err != nil {
		return nil, err
	}
	c := rewardCursor{b: v}
	f := c.u8()
	out := &models.RewardAdaPots{Epoch: epoch}
	out.Treasury = types.Uint64(c.u64())
	out.Reserves = types.Uint64(c.u64())
	out.Fees = types.Uint64(c.u64())
	out.Rewards = types.Uint64(c.u64())
	out.CapturedSlot = c.u64()
	imported := c.u64()
	if f&1 != 0 {
		i := types.Uint64(imported)
		out.ImportedEpochFees = &i
	}
	return out, c.err()
}

func encodeRewardLikelihoodState(st *models.RewardLikelihoodState) []byte {
	v := []byte{flag(st.Complete, 1)}
	for _, n := range []uint64{
		uint64(st.RewardPot), st.CapturedSlot, st.BoundarySlot,
	} {
		v = appendU64(v, n)
	}
	return v
}

func decodeRewardLikelihoodState(
	k, v []byte,
) (*models.RewardLikelihoodState, error) {
	epoch, pool, err := badgerutxo.DecodeRewardLikelihoodKey(k)
	if err != nil {
		return nil, err
	}
	if pool != nil {
		return nil, errRewardInputRow
	}
	c := rewardCursor{b: v}
	f := c.u8()
	out := &models.RewardLikelihoodState{Epoch: epoch, Complete: f&1 != 0}
	out.RewardPot = types.Uint64(c.u64())
	out.CapturedSlot = c.u64()
	out.BoundarySlot = c.u64()
	return out, c.err()
}

func encodeRewardPoolLikelihood(p *models.RewardPoolLikelihood) []byte {
	v := appendU64(nil, math.Float64bits(p.PerformanceEstimate))
	return append(v, p.LogWeights...)
}

func decodeRewardPoolLikelihood(
	k, v []byte,
) (*models.RewardPoolLikelihood, error) {
	epoch, pool, err := badgerutxo.DecodeRewardLikelihoodKey(k)
	if err != nil {
		return nil, err
	}
	if pool == nil || len(v) < 8 {
		return nil, errRewardInputRow
	}
	return &models.RewardPoolLikelihood{
		Epoch:               epoch,
		PoolKeyHash:         slices.Clone(pool),
		PerformanceEstimate: math.Float64frombits(binary.BigEndian.Uint64(v)),
		LogWeights:          slices.Clone(v[8:]),
	}, nil
}

func encodeRewardFailure(slot uint64, reason string) []byte {
	return append(appendU64(nil, slot), reason...)
}

func decodeRewardFailure(v []byte) (string, uint64, error) {
	if len(v) < 8 {
		return "", 0, errRewardInputRow
	}
	return string(v[8:]), binary.BigEndian.Uint64(v), nil
}

// rewardInputRows turns a commit's reward input changes into row puts. A
// change reads the rows the store holds as the changes before it left them,
// which the commit's own earlier puts are not yet in.
type rewardInputRows struct {
	s    *Set
	rows []badgerutxo.RowPut
	// written holds the rows an earlier change of the commit put, by key,
	// nil for a deleted row.
	written map[string][]byte
	// bulk marks the epochs whose stake rows are written under a tombstone.
	bulk map[uint64]bool
	// wiped marks the epochs whose stake rows an earlier change of the commit
	// wiped.
	wiped map[uint64]bool
	// asOf is the slot a rollback in the same commit leaves the set at, nil
	// without one: the rows the commit's changes start from are those of the
	// set as of it, not the committed ones.
	asOf *uint64
	// marks are the stake epoch marks as the commit's changes left them, read
	// on first use.
	marks map[uint64]*stakeMark
	// spanStaged is set once a change of the commit put stake spans, which
	// the committed rows no longer describe.
	spanStaged bool
	// closed are the spans the commit closed.
	closed []closedSpan
	// replacedAt is the slot of the capture the commit stores for an epoch
	// it replaces: the slot a rollback undoes the replacement at.
	replacedAt map[uint64]uint64
	// capture are the commit's changes to the stake capture record.
	capture []badgerutxo.StakeCaptureOp
}

func (b *rewardInputRows) get(k []byte) ([]byte, bool, error) {
	if v, ok := b.written[string(k)]; ok {
		return v, v != nil, nil
	}
	return b.s.store.Row(k)
}

func (b *rewardInputRows) put(slot uint64, k, v []byte) {
	b.rows = append(b.rows, badgerutxo.RowPut{Slot: slot, Key: k, Value: v})
	b.written[string(k)] = v
}

func (b *rewardInputRows) del(slot uint64, k []byte) {
	b.rows = append(
		b.rows, badgerutxo.RowPut{Slot: slot, Key: k, Delete: true},
	)
	b.written[string(k)] = nil
}

// keys lists the keys under prefix as the commit's earlier changes left
// them.
func (b *rewardInputRows) keys(prefix []byte) ([][]byte, error) {
	set := map[string]struct{}{}
	err := b.s.store.Rows(prefix, func(k, _ []byte) error {
		set[string(k)] = struct{}{}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for k, v := range b.written {
		if !bytes.HasPrefix([]byte(k), prefix) {
			continue
		}
		if v == nil {
			delete(set, k)
		} else {
			set[k] = struct{}{}
		}
	}
	out := make([][]byte, 0, len(set))
	for k := range set {
		out = append(out, []byte(k))
	}
	slices.SortFunc(out, bytes.Compare)
	return out, nil
}

var errStop = errors.New("stop")

// hasStakeRows reports whether the stake rows of epoch exist after the
// commit's earlier changes.
func (b *rewardInputRows) hasStakeRows(epoch uint64) (bool, error) {
	if b.bulk[epoch] {
		return true, nil
	}
	if b.wiped[epoch] {
		return false, nil
	}
	found := false
	err := b.s.store.Rows(
		badgerutxo.RewardStakeInputEpochPrefix(epoch),
		func(_, _ []byte) error {
			found = true
			return errStop
		},
	)
	if err != nil && !errors.Is(err, errStop) {
		return false, err
	}
	return found, nil
}

func (b *rewardInputRows) apply(c ledger.RewardInputChange) error {
	switch c.Kind {
	case ledger.RewardInputPots:
		b.put(
			c.Pots.CapturedSlot, badgerutxo.RewardPotsKey(c.Pots.Epoch),
			encodeRewardPots(c.Pots),
		)
	case ledger.RewardInputSnapshot:
		b.put(
			ledger.RewardInputSlot(
				c.Snapshot.CapturedSlot,
				c.Snapshot.BoundarySlot,
			),
			badgerutxo.RewardSnapshotKey(
				c.Snapshot.Epoch, badgerutxo.RewardSnapshotHeader,
				c.Snapshot.SnapshotType,
			),
			encodeRewardSnapshot(c.Snapshot),
		)
	case ledger.RewardInputPools:
		for _, p := range c.Pools {
			k, err := badgerutxo.RewardPoolInputKey(p.Epoch, p.PoolKeyHash)
			if err != nil {
				return err
			}
			b.put(
				ledger.RewardInputSlot(p.CapturedSlot, p.BoundarySlot),
				k,
				encodeRewardPool(p),
			)
		}
	case ledger.RewardInputReplace:
		keys, err := b.keys(badgerutxo.RewardPoolInputEpochPrefix(c.Epoch))
		if err != nil {
			return err
		}
		for _, k := range keys {
			v, _, err := b.get(k)
			if err != nil {
				return err
			}
			p, err := decodeRewardPool(k, v)
			if err != nil {
				return err
			}
			// Journaled at the replacement's slot, so a rollback that undoes
			// the replacement brings the row back.
			b.del(max(
				ledger.RewardInputSlot(p.CapturedSlot, p.BoundarySlot),
				b.replacedAt[c.Epoch],
			), k)
		}
		if err := b.voidDelta(c.Epoch, b.replacedAt[c.Epoch]); err != nil {
			return err
		}
		b.rows = append(b.rows, badgerutxo.RowPut{
			Key:        badgerutxo.RewardStakeInputEpochPrefix(c.Epoch),
			WipePrefix: true,
		})
		b.wiped[c.Epoch] = true
		delete(b.bulk, c.Epoch)
	case ledger.RewardInputStakes:
		return b.stakes(c)
	case ledger.RewardInputStakeDelta:
		return b.stakeDelta(c)
	case ledger.RewardInputCapture:
		b.stakeCapture(c)
	case ledger.RewardInputPending:
		return b.pending(c.Pending)
	case ledger.RewardInputLikelihood:
		return b.likelihood(c.Likelihood, c.LikelihoodPools)
	case ledger.RewardInputPrune:
		return b.prune(c.PruneBelow)
	default:
		return fmt.Errorf("utxoset: unknown reward input change %d", c.Kind)
	}
	return nil
}

// likelihood writes state and replaces the pool rows of its epoch, every
// row journaled at the state's boundary slot.
func (b *rewardInputRows) likelihood(
	state *models.RewardLikelihoodState,
	pools []*models.RewardPoolLikelihood,
) error {
	slot := state.BoundarySlot
	keys, err := b.keys(badgerutxo.RewardLikelihoodPoolPrefix(state.Epoch))
	if err != nil {
		return err
	}
	for _, k := range keys {
		b.del(slot, k)
	}
	b.put(
		slot, badgerutxo.RewardLikelihoodStateKey(state.Epoch),
		encodeRewardLikelihoodState(state),
	)
	for _, p := range pools {
		k, err := badgerutxo.RewardLikelihoodPoolKey(state.Epoch, p.PoolKeyHash)
		if err != nil {
			return err
		}
		b.put(slot, k, encodeRewardPoolLikelihood(p))
	}
	return nil
}

// pending replaces the pending stake-input rows with entries.
func (b *rewardInputRows) pending(
	entries []ledger.RewardStakeInputsPendingEntry,
) error {
	keys, err := b.keys([]byte{badgerutxo.RewardSnapshotTag})
	if err != nil {
		return err
	}
	for _, k := range keys {
		if _, kind, _, err := badgerutxo.DecodeRewardSnapshotKey(k); err != nil {
			return err
		} else if kind != badgerutxo.RewardSnapshotPending {
			continue
		}
		v, ok, err := b.get(k)
		if err != nil {
			return err
		}
		if ok && len(v) == 8 {
			b.del(binary.BigEndian.Uint64(v), k)
		}
	}
	for _, e := range entries {
		b.put(
			e.BoundarySlot, badgerutxo.RewardStakePendingKey(e.Epoch),
			appendU64(nil, e.BoundarySlot),
		)
	}
	return nil
}

func (b *rewardInputRows) stakes(c ledger.RewardInputChange) error {
	if c.Complete {
		done, err := b.stakeSet(c)
		if err != nil || done {
			return err
		}
	}
	var converted map[uint64]bool
	for _, s := range c.Stakes {
		if !converted[s.Epoch] {
			if converted == nil {
				converted = map[uint64]bool{}
			}
			converted[s.Epoch] = true
			if err := b.convertDelta(s.Epoch); err != nil {
				return err
			}
		}
	}
	for _, s := range c.Stakes {
		slot := ledger.RewardInputSlot(s.CapturedSlot, s.BoundarySlot)
		k, err := badgerutxo.RewardStakeInputKey(
			s.Epoch, s.PoolKeyHash, s.CredentialTag, s.StakingKey,
		)
		if err != nil {
			return err
		}
		if !b.bulk[s.Epoch] {
			has, err := b.hasStakeRows(s.Epoch)
			if err != nil {
				return err
			}
			if !has {
				b.rows = append(b.rows, badgerutxo.RowPut{
					Slot: slot,
					Key: badgerutxo.RewardStakeInputEpochPrefix(
						s.Epoch,
					),
					TombstonePrefix: true,
				})
				b.bulk[s.Epoch] = true
			}
		}
		// Rows an earlier commit left under the epoch have no tombstone
		// of this one, so a put over them keeps its own journal entry.
		b.rows = append(b.rows, badgerutxo.RowPut{
			Slot: slot, Key: k, Value: encodeRewardStake(s),
			SkipJournal: b.bulk[s.Epoch],
		})
	}
	return nil
}

// stakeInputPrunePrefixes lists the epoch prefixes of stake rows below below,
// newest first.
func (s *Set) stakeInputPrunePrefixes(below uint64) ([][]byte, error) {
	if below == 0 {
		return nil, nil
	}
	var out [][]byte
	tag := byte(badgerutxo.RewardStakeInputTag)
	limit := append(
		binary.BigEndian.AppendUint64([]byte{tag}, below-1),
		bytes.Repeat([]byte{0xff}, 80)...,
	)
	for {
		k, ok, err := s.store.LastKeyAtOrBelow([]byte{tag}, limit)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		epoch := binary.BigEndian.Uint64(k[1:9])
		out = append(out, binary.BigEndian.AppendUint64([]byte{tag}, epoch))
		if epoch == 0 {
			break
		}
		limit = append(
			binary.BigEndian.AppendUint64([]byte{tag}, epoch-1),
			bytes.Repeat([]byte{0xff}, 80)...,
		)
	}
	return out, nil
}

// PruneRewardRowsBefore deletes the stake input rows and the derived reward
// rows of every epoch below below, a prefix at a time in store transactions of
// their own, without journal entries. It takes no ledger lock, so block
// application and header reads run between the transactions. These are the
// rows the prune of a commit deletes: that prune, applied afterwards, finds
// the prefixes empty and only drops the marks and spans. A stop part way
// leaves epochs below the window partly deleted, which the next call, or the
// commit prune, finishes. It stops between prefixes once ctx is done.
func (s *Set) PruneRewardRowsBefore(ctx context.Context, below uint64) error {
	inputs, err := s.stakeInputPrunePrefixes(below)
	if err != nil {
		return err
	}
	derived, err := s.pruneDerived(below)
	if err != nil {
		return err
	}
	for _, p := range slices.Concat(inputs, derived) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.store.WipePrefixRows(p); err != nil {
			return err
		}
	}
	return nil
}

// prune drops the stake rows of every epoch below below, newest first,
// without journal entries: a rollback does not bring them back. The pool and
// snapshot rows stay, as the metadata store keeps them, so the stake rows of
// an epoch can be rebuilt from them.
func (b *rewardInputRows) prune(below uint64) error {
	if below == 0 {
		return nil
	}
	prefixes, err := b.s.stakeInputPrunePrefixes(below)
	if err != nil {
		return err
	}
	for _, prefix := range prefixes {
		epoch := binary.BigEndian.Uint64(prefix[1:9])
		b.rows = append(
			b.rows,
			badgerutxo.RowPut{Key: prefix, WipePrefix: true},
		)
		b.wiped[epoch] = true
		delete(b.bulk, epoch)
	}
	return b.pruneSpans(below)
}

// stakeCapture turns a change to the capture record into the op the store
// applies once the commit is in.
func (b *rewardInputRows) stakeCapture(c ledger.RewardInputChange) {
	creds := func(refs []models.StakeCredentialRef) []badgerutxo.CaptureCredential {
		out := make([]badgerutxo.CaptureCredential, 0, len(refs))
		for _, ref := range refs {
			out = append(out, badgerutxo.CaptureCredential{
				Tag: ref.Tag, Key: slices.Clone(ref.Key),
			})
		}
		return out
	}
	op := badgerutxo.StakeCaptureOp{Epoch: c.Epoch}
	if c.Capture.Begin {
		op.Kind = badgerutxo.StakeCaptureBegin
		op.BaseEpoch, op.HasBase = c.Capture.BaseEpoch, c.Capture.HasBase
		op.ExpiryEpoch = c.Capture.ExpiryEpoch
	} else {
		op.Kind = badgerutxo.StakeCaptureFinish
		op.Valid = c.Capture.Valid
		op.Owners = creds(c.Capture.Owners)
		op.Sticky = creds(c.Capture.Sticky)
	}
	b.capture = append(b.capture, op)
}

// rewardInputPuts converts the commit's reward input changes into row puts and
// changes to the stake capture record.
func (s *Set) rewardInputPuts(
	lc ledger.LedgerChanges,
) ([]badgerutxo.RowPut, []badgerutxo.StakeCaptureOp, error) {
	if len(lc.RewardInputs) == 0 {
		return nil, nil, nil
	}
	b := &rewardInputRows{
		s: s, written: map[string][]byte{},
		bulk: map[uint64]bool{}, wiped: map[uint64]bool{},
	}
	for _, evt := range lc.Utxo {
		if evt.Cause == ledger.UtxoChangeRollback &&
			(b.asOf == nil || evt.Point.Slot < *b.asOf) {
			slot := evt.Point.Slot
			b.asOf = &slot
		}
	}
	b.replacedAt = map[uint64]uint64{}
	for _, c := range lc.RewardInputs {
		if c.Kind == ledger.RewardInputSnapshot {
			b.replacedAt[c.Snapshot.Epoch] = max(
				b.replacedAt[c.Snapshot.Epoch],
				ledger.RewardInputSlot(
					c.Snapshot.CapturedSlot, c.Snapshot.BoundarySlot,
				),
			)
		}
		if c.Kind == ledger.RewardInputStakes {
			for _, in := range c.Stakes {
				b.replacedAt[in.Epoch] = max(
					b.replacedAt[in.Epoch],
					ledger.RewardInputSlot(in.CapturedSlot, in.BoundarySlot),
				)
			}
		}
	}
	for _, c := range lc.RewardInputs {
		if err := b.apply(c); err != nil {
			return nil, nil, err
		}
	}
	return b.rows, b.capture, nil
}

// ensureRewardInputs loads the reward snapshot inputs the reward round can
// read from the metadata store into a set from before it kept them: every
// epoch's pots, snapshot, pool inputs and imported basis failure, and the
// stake inputs of the newest epochs.
func (s *Set) ensureRewardInputs(
	ctx context.Context,
	ldb ledgerdb.LedgerDB,
) error {
	loaded, err := s.store.RewardInputsLoaded()
	if err != nil {
		return fmt.Errorf("utxoset: read the reward input marker: %w", err)
	}
	if loaded {
		return nil
	}
	txn := ldb.Begin(ctx, false)
	defer txn.Release()
	epochs, err := ldb.GetEpochs(txn)
	if err != nil {
		return fmt.Errorf("utxoset: read epochs: %w", err)
	}
	var newest uint64
	for _, e := range epochs {
		newest = max(newest, e.EpochId)
	}
	var stakes int
	err = s.store.LoadRewardInputs(func(
		put func(k, v []byte) error,
		tombstone func(slot uint64, prefix []byte) error,
	) error {
		for _, e := range epochs {
			pots, err := ldb.GetRewardAdaPots(e.EpochId, txn)
			if err != nil {
				return err
			}
			if pots != nil {
				err = put(
					badgerutxo.RewardPotsKey(e.EpochId),
					encodeRewardPots(pots),
				)
				if err != nil {
					return err
				}
				err = tombstone(
					pots.CapturedSlot, badgerutxo.RewardPotsKey(e.EpochId),
				)
				if err != nil {
					return err
				}
			}
			n, err := s.loadRewardEpoch(
				ldb, txn, e.EpochId,
				e.EpochId+uint64(ledger.RewardInputEpochWindow) >= newest,
				put, tombstone,
			)
			if err != nil {
				return fmt.Errorf("epoch %d: %w", e.EpochId, err)
			}
			stakes += n
		}
		return s.loadPendingStakeInputs(ldb, txn, put, tombstone)
	})
	if err != nil {
		return fmt.Errorf("utxoset: load reward inputs: %w", err)
	}
	s.logger.Info(
		"loaded reward inputs into the live UTxO set",
		"epochs", len(epochs), "stake_rows", stakes,
	)
	return nil
}

// loadPendingStakeInputs carries the pending stake-input record into the set,
// so an epoch whose stake rows were only partly written stays marked
// incomplete in the set.
func (s *Set) loadPendingStakeInputs(
	ldb ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	put func(k, v []byte) error,
	tombstone func(slot uint64, prefix []byte) error,
) error {
	raw, err := ldb.GetSyncState(models.RewardStakeInputsPendingKey, txn)
	if err != nil {
		return err
	}
	entries, err := ledger.ParseRewardStakeInputsPending(raw)
	if err != nil {
		return err
	}
	for _, e := range entries {
		k := badgerutxo.RewardStakePendingKey(e.Epoch)
		if err := put(k, appendU64(nil, e.BoundarySlot)); err != nil {
			return err
		}
		if err := tombstone(e.BoundarySlot, k); err != nil {
			return err
		}
	}
	return nil
}

// rewardSeedFailure reads the imported basis failure with the slot it was
// captured at. A LedgerDB that cannot report the slot falls back to the
// epoch's snapshot slot, or 0.
func rewardSeedFailure(
	ldb ledgerdb.LedgerDB,
	epoch uint64,
	snap *models.RewardSnapshot,
	txn ledgerdb.Txn,
) (string, uint64, error) {
	if r, ok := ldb.(ledgerdb.RewardSeedFailureSlotReader); ok {
		return r.GetRewardSeedFailureSlot(epoch, rewardSnapshotMark, txn)
	}
	reason, err := ldb.GetRewardSeedFailure(epoch, rewardSnapshotMark, txn)
	if err != nil || reason == "" {
		return "", 0, err
	}
	var slot uint64
	if snap != nil {
		slot = snap.CapturedSlot
	}
	return reason, slot, nil
}

func (s *Set) loadRewardEpoch(
	ldb ledgerdb.LedgerDB,
	txn ledgerdb.Txn,
	epoch uint64,
	withStakes bool,
	put func(k, v []byte) error,
	tombstone func(slot uint64, prefix []byte) error,
) (int, error) {
	snap, err := ldb.GetRewardSnapshot(epoch, rewardSnapshotMark, txn)
	if err != nil {
		return 0, err
	}
	if snap != nil {
		k := badgerutxo.RewardSnapshotKey(
			epoch, badgerutxo.RewardSnapshotHeader, rewardSnapshotMark,
		)
		if err := put(k, encodeRewardSnapshot(snap)); err != nil {
			return 0, err
		}
		err = tombstone(
			ledger.RewardInputSlot(snap.CapturedSlot, snap.BoundarySlot), k,
		)
		if err != nil {
			return 0, err
		}
	}
	reason, slot, err := rewardSeedFailure(ldb, epoch, snap, txn)
	if err != nil {
		return 0, err
	}
	if reason != "" {
		k := badgerutxo.RewardSnapshotKey(
			epoch, badgerutxo.RewardSnapshotFailure, rewardSnapshotMark,
		)
		if err := put(k, encodeRewardFailure(slot, reason)); err != nil {
			return 0, err
		}
		if err := tombstone(slot, k); err != nil {
			return 0, err
		}
	}
	pools, err := ldb.GetRewardPoolInputs(epoch, txn)
	if err != nil {
		return 0, err
	}
	poolSlot := uint64(math.MaxUint64)
	for _, p := range pools {
		k, err := badgerutxo.RewardPoolInputKey(epoch, p.PoolKeyHash)
		if err != nil {
			return 0, err
		}
		if err := put(k, encodeRewardPool(p)); err != nil {
			return 0, err
		}
		poolSlot = min(
			poolSlot, ledger.RewardInputSlot(p.CapturedSlot, p.BoundarySlot),
		)
	}
	if len(pools) > 0 {
		err := tombstone(poolSlot, badgerutxo.RewardPoolInputEpochPrefix(epoch))
		if err != nil {
			return 0, err
		}
	}
	if !withStakes {
		return 0, nil
	}
	stakes, err := ldb.GetRewardStakeInputs(epoch, txn)
	if err != nil {
		return 0, err
	}
	stakeSlot := uint64(math.MaxUint64)
	for _, st := range stakes {
		k, err := badgerutxo.RewardStakeInputKey(
			epoch, st.PoolKeyHash, st.CredentialTag, st.StakingKey,
		)
		if err != nil {
			return 0, err
		}
		if err := put(k, encodeRewardStake(st)); err != nil {
			return 0, err
		}
		stakeSlot = min(
			stakeSlot, ledger.RewardInputSlot(st.CapturedSlot, st.BoundarySlot),
		)
	}
	if len(stakes) > 0 {
		err := tombstone(
			stakeSlot, badgerutxo.RewardStakeInputEpochPrefix(epoch),
		)
		if err != nil {
			return 0, err
		}
	}
	return len(stakes), nil
}

// RewardInputsLoaded reports whether the set holds the reward snapshot inputs
// of every epoch reward calculation can read.
func (s *Set) RewardInputsLoaded() (bool, error) {
	return s.store.RewardInputsLoaded()
}

func (s *Set) rewardRow(k []byte, asOf *uint64) ([]byte, bool, error) {
	if asOf == nil {
		return s.store.Row(k)
	}
	return s.store.RowAt(k, *asOf)
}

func (s *Set) rewardRows(
	prefix []byte,
	asOf *uint64,
	fn func(k, v []byte) error,
) error {
	return s.rewardRowsBetween(prefix, nil, nil, asOf, fn)
}

// rewardRowsBetween is rewardRows for the keys from up to, not including, to.
func (s *Set) rewardRowsBetween(
	prefix, from, to []byte,
	asOf *uint64,
	fn func(k, v []byte) error,
) error {
	if asOf == nil {
		return s.store.RowsBetween(prefix, from, to, fn)
	}
	return s.store.RowsAtBetween(prefix, from, to, *asOf, fn)
}

// RewardPots returns the epoch's ADA pots, nil when the set holds none.
func (s *Set) RewardPots(
	epoch uint64,
	asOf *uint64,
) (*models.RewardAdaPots, error) {
	k := badgerutxo.RewardPotsKey(epoch)
	v, ok, err := s.rewardRow(k, asOf)
	if err != nil || !ok {
		return nil, err
	}
	return decodeRewardPots(k, v)
}

// RewardLikelihoodStates returns every likelihood state the set holds,
// oldest epoch first.
func (s *Set) RewardLikelihoodStates(
	asOf *uint64,
) ([]*models.RewardLikelihoodState, error) {
	var out []*models.RewardLikelihoodState
	err := s.rewardRows(
		badgerutxo.RewardLikelihoodStatePrefix(), asOf,
		func(k, v []byte) error {
			st, err := decodeRewardLikelihoodState(k, v)
			if err != nil {
				return err
			}
			out = append(out, st)
			return nil
		},
	)
	return out, err
}

// RewardPoolLikelihoodRows returns the pool likelihoods of epoch's state,
// ordered by pool.
func (s *Set) RewardPoolLikelihoodRows(
	epoch uint64,
	asOf *uint64,
) ([]*models.RewardPoolLikelihood, error) {
	var out []*models.RewardPoolLikelihood
	err := s.rewardRows(
		badgerutxo.RewardLikelihoodPoolPrefix(epoch), asOf,
		func(k, v []byte) error {
			p, err := decodeRewardPoolLikelihood(k, v)
			if err != nil {
				return err
			}
			out = append(out, p)
			return nil
		},
	)
	return out, err
}

// RewardSnapshotRow returns the snapshot header, nil when the set holds none.
func (s *Set) RewardSnapshotRow(
	epoch uint64, typ string, asOf *uint64,
) (*models.RewardSnapshot, error) {
	k := badgerutxo.RewardSnapshotKey(
		epoch,
		badgerutxo.RewardSnapshotHeader,
		typ,
	)
	v, ok, err := s.rewardRow(k, asOf)
	if err != nil || !ok {
		return nil, err
	}
	return decodeRewardSnapshot(k, v)
}

// RewardFailureRow returns the imported basis failure and the slot it was
// captured at; the reason is empty when the set holds none.
func (s *Set) RewardFailureRow(
	epoch uint64, typ string, asOf *uint64,
) (string, uint64, error) {
	k := badgerutxo.RewardSnapshotKey(
		epoch,
		badgerutxo.RewardSnapshotFailure,
		typ,
	)
	v, ok, err := s.rewardRow(k, asOf)
	if err != nil || !ok {
		return "", 0, err
	}
	return decodeRewardFailure(v)
}

// RewardPoolRows returns the epoch's pool inputs ordered by pool.
func (s *Set) RewardPoolRows(
	epoch uint64, asOf *uint64,
) ([]*models.RewardPoolInput, error) {
	var out []*models.RewardPoolInput
	err := s.rewardRows(
		badgerutxo.RewardPoolInputEpochPrefix(epoch), asOf,
		func(k, v []byte) error {
			p, err := decodeRewardPool(k, v)
			if err != nil {
				return err
			}
			out = append(out, p)
			return nil
		},
	)
	return out, err
}

// RewardStakeRows returns the epoch's stake inputs ordered by pool,
// credential tag and credential, those of pools lo through hi when both are
// set.
func (s *Set) RewardStakeRows(
	epoch uint64, lo, hi []byte, asOf *uint64,
) ([]*models.RewardStakeInput, error) {
	m, marked, err := s.stakeMarkRow(epoch, asOf)
	if err != nil {
		return nil, err
	}
	if marked && m.live {
		return s.readStakeSpans(epoch, m, lo, hi, asOf)
	}
	var out []*models.RewardStakeInput
	prefix := badgerutxo.RewardStakeInputEpochPrefix(epoch)
	// Keys lead with the pool, so the pool range is a key range: a mainnet
	// epoch holds over a million stake rows, which a range of pools must not
	// read.
	var from, to []byte
	if lo != nil {
		from = append(bytes.Clone(prefix), lo...)
	}
	if hi != nil {
		to = badgerutxo.KeyAfter(append(bytes.Clone(prefix), hi...))
	}
	err = s.rewardRowsBetween(
		prefix, from, to, asOf,
		func(k, v []byte) error {
			st, err := decodeRewardStake(k, v)
			if err != nil {
				return err
			}
			if (lo != nil && bytes.Compare(st.PoolKeyHash, lo) < 0) ||
				(hi != nil && bytes.Compare(st.PoolKeyHash, hi) > 0) {
				return nil
			}
			out = append(out, st)
			return nil
		},
	)
	return out, err
}

// RewardStakePending returns the snapshots whose stake rows are still being
// written, oldest first.
func (s *Set) RewardStakePending(
	asOf *uint64,
) ([]ledger.RewardStakeInputsPendingEntry, error) {
	var out []ledger.RewardStakeInputsPendingEntry
	err := s.rewardRows(
		[]byte{badgerutxo.RewardSnapshotTag}, asOf,
		func(k, v []byte) error {
			epoch, kind, _, err := badgerutxo.DecodeRewardSnapshotKey(k)
			if err != nil || kind != badgerutxo.RewardSnapshotPending {
				return err
			}
			if len(v) != 8 {
				return errRewardInputRow
			}
			out = append(out, ledger.RewardStakeInputsPendingEntry{
				Epoch: epoch, BoundarySlot: binary.BigEndian.Uint64(v),
			})
			return nil
		},
	)
	return out, err
}

// RewardInputEpochs lists the epochs the set holds a snapshot, pool or stake
// row of, and the epochs it holds pots of, oldest first.
func (s *Set) RewardInputEpochs() (snapshots, pots []uint64, err error) {
	seen := map[uint64]struct{}{}
	for _, tag := range []byte{
		badgerutxo.RewardStakeInputTag, badgerutxo.RewardPoolInputTag,
		badgerutxo.RewardSnapshotTag,
	} {
		err = s.store.EachDistinctEpoch(tag, func(e uint64) error {
			seen[e] = struct{}{}
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
	}
	err = s.store.Rows(
		badgerutxo.RewardStakeEpochMarkPrefix(),
		func(k, v []byte) error {
			m, err := decodeStakeMark(v)
			if err != nil || !m.live {
				return err
			}
			e, err := badgerutxo.DecodeRewardStakeEpochKey(k)
			seen[e] = struct{}{}
			return err
		},
	)
	if err != nil {
		return nil, nil, err
	}
	for e := range seen {
		snapshots = append(snapshots, e)
	}
	slices.Sort(snapshots)
	err = s.store.Rows(
		[]byte{badgerutxo.RewardPotsTag},
		func(k, _ []byte) error {
			e, err := badgerutxo.DecodeRewardPotsKey(k)
			pots = append(pots, e)
			return err
		},
	)
	return snapshots, pots, err
}

// StaleStakeSnapshotEpochs lists, oldest first, the epochs holding a mark
// reward snapshot header, or a mark, set or go pool stake snapshot row, whose
// calculation version is not version.
func (s *Set) StaleStakeSnapshotEpochs(version uint) ([]uint64, error) {
	snapshots, _, err := s.RewardInputEpochs()
	if err != nil {
		return nil, err
	}
	var stale []uint64
	for _, epoch := range snapshots {
		snap, err := s.RewardSnapshotRow(epoch, rewardSnapshotMark, nil)
		if err != nil {
			return nil, err
		}
		if snap != nil && snap.CalculationVersion != version {
			stale = append(stale, epoch)
		}
	}
	err = s.store.EachSnapshot(func(r badgerutxo.SnapshotRow) error {
		if r.Type == models.PoolStakeSnapshotTypeActive {
			return nil
		}
		sn, err := decodeSnapshot(r)
		if err != nil {
			return err
		}
		if sn.CalculationVersion != version {
			stale = append(stale, r.Epoch)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(stale)
	return slices.Compact(stale), nil
}

var (
	_ ledger.RewardInputsReader = (*Set)(nil)
	_ ledger.RewardRowPruner    = (*Set)(nil)
)
