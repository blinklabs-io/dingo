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
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger"
)

var _ ledger.StakeCaptureReader = (*Set)(nil)

// stakeCaptureView is the set's maintained pool stake and stake spans as one
// read sees them.
type stakeCaptureView struct{ v *badgerutxo.PoolStakeView }

func refsOf(in []badgerutxo.CaptureCredential) []models.StakeCredentialRef {
	out := make([]models.StakeCredentialRef, 0, len(in))
	for _, c := range in {
		out = append(out, models.NewStakeCredentialRef(c.Tag, c.Key))
	}
	return out
}

func (c stakeCaptureView) Pools(
	expiryEpoch uint64,
) ([]models.RewardPoolLiveStake, error) {
	pools, err := c.v.Pools(expiryEpoch)
	if err != nil {
		return nil, err
	}
	out := make([]models.RewardPoolLiveStake, 0, len(pools))
	for _, p := range pools {
		out = append(out, models.RewardPoolLiveStake{
			PoolKeyHash: bytes.Clone(p.Pool),
			Stake:       p.Stake,
			Delegators:  p.Delegators,
			Funded:      p.Funded,
		})
	}
	return out, nil
}

func (c stakeCaptureView) Contribution(
	tag uint8,
	key []byte,
) ([]byte, uint64, uint64, bool, error) {
	return c.v.Contribution(tag, key)
}

func (c stakeCaptureView) AccountsExpiringBetween(
	lo, hi uint64,
) ([]models.StakeCredentialRef, error) {
	refs, err := c.v.AccountsExpiringBetween(lo, hi)
	return refsOf(refs), err
}

func (c stakeCaptureView) Record() (ledger.StakeCaptureRecord, bool, error) {
	r, ok, err := c.v.Record()
	if err != nil || !ok {
		return ledger.StakeCaptureRecord{}, false, err
	}
	return ledger.StakeCaptureRecord{
		Epoch: r.Epoch, BaseEpoch: r.BaseEpoch, HasBase: r.HasBase,
		Valid: r.Valid, RollbackSeq: r.RollbackSeq, Cutoff: r.Cutoff,
		Owners: refsOf(r.Owners), ExpiryEpoch: r.ExpiryEpoch,
	}, true, nil
}

func (c stakeCaptureView) RollbackSeq() (uint64, error) {
	return c.v.RollbackSeq()
}

func (c stakeCaptureView) Dirty(
	cutoff uint64,
) ([]models.StakeCredentialRef, error) {
	d, err := c.v.Dirty(cutoff)
	return refsOf(d), err
}

func (c stakeCaptureView) StakeMarks() (map[uint64]bool, error) {
	marks := map[uint64]bool{}
	err := c.v.Each(
		badgerutxo.RewardStakeEpochMarkPrefix(),
		func(k, v []byte) error {
			epoch, err := badgerutxo.DecodeRewardStakeEpochKey(k)
			if err != nil {
				return err
			}
			m, err := decodeStakeMark(v)
			if err != nil {
				return err
			}
			marks[epoch] = m.live
			return nil
		},
	)
	return marks, err
}

var errFound = errors.New("found")

func (c stakeCaptureView) HasStakeRows(epoch uint64) (bool, error) {
	err := c.v.Each(
		badgerutxo.RewardStakeInputEpochPrefix(epoch),
		func(_, _ []byte) error { return errFound },
	)
	if errors.Is(err, errFound) {
		return true, nil
	}
	return false, err
}

func (c stakeCaptureView) OpenInputs(
	refs []models.StakeCredentialRef,
) ([]*models.RewardStakeInput, error) {
	var out []*models.RewardStakeInput
	for _, ref := range refs {
		idx, ok, err := c.v.Row(badgerutxo.OpenSpanKey(ref.Tag, ref.Key))
		if err != nil || !ok {
			if err != nil {
				return nil, err
			}
			continue
		}
		pool, first, err := badgerutxo.DecodeOpenSpan(idx)
		if err != nil {
			return nil, err
		}
		k, err := badgerutxo.RewardStakeSpanKey(pool, ref.Tag, ref.Key, first)
		if err != nil {
			return nil, err
		}
		v, ok, err := c.v.Row(k)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf(
				"utxoset: open span index names a missing span of %d:%x",
				ref.Tag, ref.Key,
			)
		}
		sp, err := decodeStakeSpan(k, v)
		if err != nil {
			return nil, err
		}
		if sp.last != badgerutxo.RewardSpanOpen {
			return nil, fmt.Errorf(
				"utxoset: open span index names a closed span of %d:%x",
				ref.Tag, ref.Key,
			)
		}
		out = append(out, sp.input(0, stakeMark{}))
	}
	return out, nil
}

// ViewStakeCapture runs fn over the maintained pool stake, dirty credentials
// and stake spans as one read sees them. ok is false when the set keeps no
// pool stake or no span index.
func (s *Set) ViewStakeCapture(
	fn func(ledger.StakeCaptureView) error,
) (bool, error) {
	indexed, err := s.store.SpanIndexKept()
	if err != nil || !indexed {
		return false, err
	}
	return s.store.ViewPoolStake(func(v *badgerutxo.PoolStakeView) error {
		return fn(stakeCaptureView{v})
	})
}

// InvalidateStakeCapture drops the maintained pool stake rows and capture
// state; the next open builds them again.
func (s *Set) InvalidateStakeCapture() error {
	return s.store.InvalidatePoolStake()
}

// ensureDerivedRows builds the rows the store derives from the accounts, stake
// sums and stake spans when it does not keep them.
func (s *Set) ensureDerivedRows() error {
	if err := s.store.EnsureDRepPower(); err != nil {
		return err
	}
	if err := s.store.EnsurePoolStake(); err != nil {
		return err
	}
	return s.store.EnsureSpanIndex()
}
