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
	"encoding/binary"
	"maps"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/stretchr/testify/require"
)

func stakeCredRef(k uint32) models.StakeCredentialRef {
	cred := make([]byte, 28)
	binary.BigEndian.PutUint32(cred, k)
	return models.NewStakeCredentialRef(uint8(k%2), cred) //nolint:gosec // 0 or 1
}

// requireSpanIndex requires the open-span index to name exactly the open
// spans.
func requireSpanIndex(t *testing.T, s *Set) {
	t.Helper()
	open := map[string]string{}
	require.NoError(t, s.store.Rows(
		badgerutxo.RewardStakeSpanPrefix(),
		func(k, v []byte) error {
			sp, err := decodeStakeSpan(k, v)
			if err != nil {
				return err
			}
			if sp.last == badgerutxo.RewardSpanOpen {
				open[string(append([]byte{sp.tag}, sp.cred...))] =
					string(sp.pool) + string(binary.BigEndian.AppendUint64(nil, sp.first))
			}
			return nil
		},
	))
	indexed := map[string]string{}
	require.NoError(t, s.store.Rows(
		[]byte{badgerutxo.OpenSpanTag},
		func(k, v []byte) error {
			indexed[string(k[1:])] = string(v)
			return nil
		},
	))
	require.Equal(t, open, indexed, "the open-span index differs from the open spans")
}

// A delta capture stores the set the full rows store, with the pools it
// excludes left out, through opened, closed, moved and unchanged credentials,
// and a rollback of captures restores both the rows and the open-span index.
func TestStakeDeltaStoresTheSetTheFullRowsStore(t *testing.T) {
	t.Parallel()
	p := newStakePair(t)
	w := newStakeWorld(7, 400)
	const excludedPool = 5
	rowsWithout := func(epoch uint64, excluded bool) []*models.RewardStakeInput {
		rows := w.rows(epoch)
		if !excluded {
			return rows
		}
		kept := rows[:0]
		for _, r := range rows {
			if !bytes.Equal(r.PoolKeyHash, stakePoolHash(excludedPool)) {
				kept = append(kept, r)
			}
		}
		return kept
	}
	p.capture(10, w.rows(10))
	requireSpanIndex(t, p.delta)
	require.Positive(t, countRows(t, p.delta, badgerutxo.OpenSpanTag))

	for epoch := uint64(11); epoch <= 16; epoch++ {
		before := maps.Clone(w.creds)
		w.step()
		excluded := epoch >= 13
		rows := rowsWithout(epoch, excluded)
		var candidates []models.StakeCredentialRef
		for k, c := range w.creds {
			if o, ok := before[k]; !ok || o != c {
				candidates = append(candidates, stakeCredRef(k))
			}
		}
		for k := range before {
			if _, ok := w.creds[k]; !ok {
				candidates = append(candidates, stakeCredRef(k))
			}
		}
		var pools [][]byte
		if excluded {
			pools = [][]byte{stakePoolHash(excludedPool)}
		}
		byCred := map[string]*models.RewardStakeInput{}
		for _, r := range rows {
			byCred[string(r.StakingKey)] = r
		}
		var inputs []*models.RewardStakeInput
		for _, ref := range candidates {
			if r, ok := byCred[string(ref.Key)]; ok {
				inputs = append(inputs, r)
			}
		}
		stored := rows
		p.apply(stakeSlot(epoch), func(delta bool) []ledger.RewardInputChange {
			if !delta {
				return []ledger.RewardInputChange{
					{Kind: ledger.RewardInputReplace, Epoch: epoch},
					{
						Kind: ledger.RewardInputStakes, Epoch: epoch,
						Stakes: cloneStakes(stored),
					},
				}
			}
			return []ledger.RewardInputChange{{
				Kind: ledger.RewardInputStakeDelta, Epoch: epoch,
				BaseEpoch: epoch - 1, Stakes: cloneStakes(inputs),
				Candidates: candidates, ExcludedPools: pools,
				CapturedSlot: stakeSlot(epoch) - 1, BoundarySlot: stakeSlot(epoch),
			}}
		})
		p.sameLive(epoch, "delta capture")
		requireSpanIndex(t, p.delta)
	}

	p.rollback(stakeSlot(12))
	p.same(12, "after the rollback")
	requireSpanIndex(t, p.delta)
}

// A delta over a base that is not the newest live mark is refused rather than
// stored.
func TestStakeDeltaRefusesABaseThatIsNotTheNewestMark(t *testing.T) {
	t.Parallel()
	set := openStakeSet(t, t.TempDir())
	w := newStakeWorld(8, 50)
	for _, epoch := range []uint64{10, 11} {
		tip := stakePoint(stakeSlot(epoch))
		require.NoError(t, set.ApplyLedgerChanges(
			&tip, ledger.LedgerChanges{RewardInputs: []ledger.RewardInputChange{{
				Kind: ledger.RewardInputStakes, Epoch: epoch,
				Stakes: w.rows(epoch), Complete: true,
			}}},
		))
	}
	tip := stakePoint(stakeSlot(12))
	err := set.ApplyLedgerChanges(
		&tip, ledger.LedgerChanges{RewardInputs: []ledger.RewardInputChange{{
			Kind: ledger.RewardInputStakeDelta, Epoch: 12, BaseEpoch: 10,
			CapturedSlot: stakeSlot(12) - 1, BoundarySlot: stakeSlot(12),
		}}},
	)
	require.ErrorContains(t, err, "not over the newest mark")
}
