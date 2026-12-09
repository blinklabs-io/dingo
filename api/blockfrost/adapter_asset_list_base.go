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
	"fmt"
	"math"
	"math/big"
	"sync"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
)

// maxAssetListBaseEntries bounds the per-asset quantities the asset list
// keeps; past it the map starts again empty.
const maxAssetListBaseEntries = 100_000

// assetListBase is the asset count and the live quantities of the assets
// listed so far, as of a settled slot, one no rollback can reach (see
// settledSlot). Counting every minted asset and summing each listed asset's
// holdings reads the whole history (on Preview 640k assets, and 1.2M holding
// rows for the first page), while the assets first minted and the holdings
// added and spent since a recent slot are a few thousand rows.
type assetListBase struct {
	mu         sync.Mutex
	valid      bool
	slot       uint64
	count      int
	quantities map[string]*big.Int
	// capacity, when set, replaces maxAssetListBaseEntries.
	capacity int
}

func assetListKey(asset models.MintedAsset) string {
	return string(asset.PolicyId) + string(asset.Name)
}

// settle brings the base to settled: it builds the base when there is none or
// the settled slot moved behind it, and otherwise moves it forward by the
// change between the two slots. The caller holds base.mu.
func (a *NodeAdapter) settleAssetList(
	txn *database.Txn,
	settled uint64,
) error {
	meta := a.db().Metadata()
	base := &a.assetList
	switch {
	case !base.valid || base.slot > settled:
		total, err := meta.CountMintedAssets(nil, txn.Metadata())
		if err != nil {
			return fmt.Errorf("count assets: %w", err)
		}
		since, err := meta.CountMintedAssetsFirstIn(
			settled, math.MaxUint64, txn.Metadata(),
		)
		if err != nil {
			return fmt.Errorf("count assets: %w", err)
		}
		base.valid, base.slot, base.count = true, settled, total-since
		base.quantities = make(map[string]*big.Int)
	case settled > base.slot:
		since, err := meta.CountMintedAssetsFirstIn(
			base.slot, settled, txn.Metadata(),
		)
		if err != nil {
			return fmt.Errorf("count assets: %w", err)
		}
		if len(base.quantities) > 0 {
			change, err := meta.GetAssetHoldingChange(
				base.slot, settled, txn.Metadata(),
			)
			if err != nil {
				return err
			}
			for key, quantity := range base.quantities {
				if delta, ok := change[key]; ok {
					quantity.Add(quantity, delta)
				}
			}
		}
		base.slot, base.count = settled, base.count+since
	}
	return nil
}

// assetListCount returns the unfiltered asset count in txn's snapshot: the
// settled count plus the assets first minted after the settled slot. A
// rollback deletes the rows of the slots it undoes and never reaches the base,
// so the count read after one is that of the chain the snapshot holds.
func (a *NodeAdapter) assetListCount(
	txn *database.Txn,
	settled uint64,
) (int, error) {
	base := &a.assetList
	base.mu.Lock()
	defer base.mu.Unlock()
	if err := a.settleAssetList(txn, settled); err != nil {
		return 0, err
	}
	since, err := a.db().Metadata().CountMintedAssetsFirstIn(
		base.slot, math.MaxUint64, txn.Metadata(),
	)
	if err != nil {
		return 0, fmt.Errorf("count assets: %w", err)
	}
	return base.count + since, nil
}

// assetListQuantities returns the live quantity of each of assets in txn's
// snapshot: the settled quantity plus the holdings added after the settled
// slot, less those spent. An asset not yet in the base is summed in full once.
func (a *NodeAdapter) assetListQuantities(
	txn *database.Txn,
	settled uint64,
	assets []models.MintedAsset,
) ([]*big.Int, error) {
	meta := a.db().Metadata()
	base := &a.assetList
	base.mu.Lock()
	defer base.mu.Unlock()
	if err := a.settleAssetList(txn, settled); err != nil {
		return nil, err
	}
	change, err := meta.GetAssetHoldingChange(
		base.slot, math.MaxUint64, txn.Metadata(),
	)
	if err != nil {
		return nil, err
	}
	missing := func() []models.MintedAsset {
		var ret []models.MintedAsset
		for _, asset := range assets {
			if _, ok := base.quantities[assetListKey(asset)]; !ok {
				ret = append(ret, asset)
			}
		}
		return ret
	}
	capacity := maxAssetListBaseEntries
	if base.capacity > 0 {
		capacity = base.capacity
	}
	absent := missing()
	if len(absent) > 0 && len(base.quantities)+len(absent) > capacity {
		// Clearing drops the page's cached assets too, so every asset on
		// the page is summed again.
		base.quantities = make(map[string]*big.Int)
		absent = missing()
	}
	if len(absent) > 0 {
		current, err := meta.GetAssetQuantitiesByPolicyAndName(
			absent, txn.Metadata(),
		)
		if err != nil {
			return nil, fmt.Errorf("get asset quantities: %w", err)
		}
		for i, asset := range absent {
			quantity := new(big.Int).Set(current[i])
			if delta, ok := change[assetListKey(asset)]; ok {
				quantity.Sub(quantity, delta)
			}
			base.quantities[assetListKey(asset)] = quantity
		}
	}
	ret := make([]*big.Int, len(assets))
	for i, asset := range assets {
		quantity := new(big.Int).Set(base.quantities[assetListKey(asset)])
		if delta, ok := change[assetListKey(asset)]; ok {
			quantity.Add(quantity, delta)
		}
		if quantity.Sign() < 0 {
			return nil, fmt.Errorf(
				"asset %x%x quantity change leaves %s",
				asset.PolicyId, asset.Name, quantity,
			)
		}
		ret[i] = quantity
	}
	return ret, nil
}
