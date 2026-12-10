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

package blockfrost

import (
	"context"
	"sync"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
)

// maxEpochStakeSliceEpochs bounds the epochs whose slice starts are kept;
// past it the cache starts again empty. An epoch keeps one key per 2000
// delegators, so even a mainnet epoch's starts are a few tens of kilobytes.
const maxEpochStakeSliceEpochs = 256

// epochStakeSlices is the slice starts of one stored stake snapshot.
type epochStakeSlices struct {
	set    models.EpochStakeSet
	starts []models.EpochStakeKey
}

// epochStakeSliceCache keeps the slice starts of settled stake snapshots by
// label. Finding the starts ranks the whole epoch, which on Preview takes
// seconds for a recent epoch, while a pool's page given the starts reads only
// that pool's rows. A snapshot's order depends only on which credentials and
// pools it holds, so the starts stay valid until the stored rows change,
// which changes their EpochStakeSet.
type epochStakeSliceCache struct {
	mu      sync.Mutex
	byLabel map[uint64]epochStakeSlices
}

func (c *epochStakeSliceCache) get(
	label uint64,
	set models.EpochStakeSet,
) ([]models.EpochStakeKey, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.byLabel[label]
	if !ok || entry.set != set {
		return nil, false
	}
	return entry.starts, true
}

func (c *epochStakeSliceCache) put(
	label uint64,
	set models.EpochStakeSet,
	starts []models.EpochStakeKey,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byLabel == nil || len(c.byLabel) >= maxEpochStakeSliceEpochs {
		c.byLabel = make(map[uint64]epochStakeSlices)
	}
	c.byLabel[label] = epochStakeSlices{set: set, starts: starts}
}

// settledPoolEpochStakes pages one pool's rows of the snapshot labelled label
// from the snapshot's slice starts. It serves only a snapshot captured at or
// before the settled slot: a rollback can replace a later one with different
// rows under the same mark. The bool is false when it does not serve the page,
// and the caller reads it with GetEpochStakes instead.
func (a *NodeAdapter) settledPoolEpochStakes(
	ctx context.Context,
	txn *database.Txn,
	label uint64,
	poolKeyHash []byte,
	limit int,
	offset int,
) ([]models.EpochStakeRow, int, bool, error) {
	meta := a.db().Metadata()
	set, found, err := meta.GetEpochStakeSet(label, txn.Metadata())
	if err != nil || !found {
		return nil, 0, false, err
	}
	settled, ok, err := a.settledSlot(ctx, txn)
	if err != nil || !ok {
		return nil, 0, false, err
	}
	if max(set.CapturedSlot, set.BoundarySlot) > settled {
		return nil, 0, false, nil
	}
	starts, ok := a.epochStakeSlices.get(label, set)
	if !ok {
		starts, err = meta.GetEpochStakeSliceStarts(label, txn.Metadata())
		if err != nil {
			return nil, 0, false, err
		}
		a.epochStakeSlices.put(label, set, starts)
	}
	rows, total, err := meta.GetPoolEpochStakesInSlices(
		label, poolKeyHash, starts, limit, offset, txn.Metadata(),
	)
	if err != nil {
		return nil, 0, false, err
	}
	return rows, total, true, nil
}
