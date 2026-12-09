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
// listed so far, as of a settled slot: more than a stability window behind
// the tip, so no rollback can change what the slots up to it hold. Counting
// every minted asset and summing each listed asset's holdings reads the whole
// history (on Preview 640k assets, and 1.2M holding rows for the first page),
// while the assets first minted and the holdings added and spent since a
// recent slot are a few thousand rows.
type assetListBase struct {
	mu         sync.Mutex
	valid      bool
	slot       uint64
	count      int
	quantities map[string]*big.Int
}

// assetListState is the asset list's view of txn's snapshot: the asset count
// and each listed asset's live quantity, from the settled base and the change
// since it.
type assetListState struct {
	count      int
	quantities []*big.Int
}

// settledSlot returns the slot more than a stability window behind the tip,
// or false while the chain is younger than a window.
func (a *NodeAdapter) settledSlot() (uint64, bool, error) {
	tip, err := a.dataTip()
	if err != nil {
		return 0, false, err
	}
	window := a.ledgerState.StabilityWindow()
	if window == 0 || tip.Point.Slot <= window {
		return 0, false, nil
	}
	return tip.Point.Slot - window, true, nil
}

// assetListFromBase returns the unfiltered asset count and the live quantity
// of each of assets. A rollback deletes the rows of the slots it undoes and
// never reaches the base, so the change read after one is that of the chain
// the snapshot holds. The base moves forward once the tip is a further
// stability window ahead, by the change between the two settled slots.
func (a *NodeAdapter) assetListFromBase(
	txn *database.Txn,
	settled uint64,
	assets []models.MintedAsset,
) (assetListState, error) {
	meta := a.db().Metadata()
	window := a.ledgerState.StabilityWindow()
	base := &a.assetList
	base.mu.Lock()
	defer base.mu.Unlock()
	switch {
	case !base.valid || base.slot > settled:
		total, err := meta.CountMintedAssets(nil, txn.Metadata())
		if err != nil {
			return assetListState{}, fmt.Errorf("count assets: %w", err)
		}
		since, err := meta.CountMintedAssetsFirstIn(
			settled, math.MaxUint64, txn.Metadata(),
		)
		if err != nil {
			return assetListState{}, fmt.Errorf("count assets: %w", err)
		}
		base.valid, base.slot, base.count = true, settled, total-since
		base.quantities = make(map[string]*big.Int)
	case settled-base.slot >= window:
		since, err := meta.CountMintedAssetsFirstIn(
			base.slot, settled, txn.Metadata(),
		)
		if err != nil {
			return assetListState{}, fmt.Errorf("count assets: %w", err)
		}
		change, err := meta.GetAssetHoldingChange(
			base.slot, settled, txn.Metadata(),
		)
		if err != nil {
			return assetListState{}, err
		}
		for key, quantity := range base.quantities {
			if delta, ok := change[key]; ok {
				quantity.Add(quantity, delta)
			}
		}
		base.slot, base.count = settled, base.count+since
	}
	since, err := meta.CountMintedAssetsFirstIn(
		base.slot, math.MaxUint64, txn.Metadata(),
	)
	if err != nil {
		return assetListState{}, fmt.Errorf("count assets: %w", err)
	}
	change, err := meta.GetAssetHoldingChange(
		base.slot, math.MaxUint64, txn.Metadata(),
	)
	if err != nil {
		return assetListState{}, err
	}
	key := func(asset models.MintedAsset) string {
		return string(asset.PolicyId) + string(asset.Name)
	}
	var missing []models.MintedAsset
	for _, asset := range assets {
		if _, ok := base.quantities[key(asset)]; !ok {
			missing = append(missing, asset)
		}
	}
	if len(missing) > 0 {
		if len(base.quantities)+len(missing) > maxAssetListBaseEntries {
			base.quantities = make(map[string]*big.Int)
		}
		current, err := meta.GetAssetQuantitiesByPolicyAndName(
			missing, txn.Metadata(),
		)
		if err != nil {
			return assetListState{}, fmt.Errorf("get asset quantities: %w", err)
		}
		for i, asset := range missing {
			quantity := new(big.Int).Set(current[i])
			if delta, ok := change[key(asset)]; ok {
				quantity.Sub(quantity, delta)
			}
			base.quantities[key(asset)] = quantity
		}
	}
	ret := assetListState{
		count:      base.count + since,
		quantities: make([]*big.Int, len(assets)),
	}
	for i, asset := range assets {
		quantity := new(big.Int).Set(base.quantities[key(asset)])
		if delta, ok := change[key(asset)]; ok {
			quantity.Add(quantity, delta)
		}
		if quantity.Sign() < 0 {
			return assetListState{}, fmt.Errorf(
				"asset %x%x quantity change leaves %s",
				asset.PolicyId, asset.Name, quantity,
			)
		}
		ret.quantities[i] = quantity
	}
	return ret, nil
}
