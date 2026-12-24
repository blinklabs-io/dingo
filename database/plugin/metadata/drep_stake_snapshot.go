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

package metadata

import (
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// DRepStakeSnapshotStore records the DRep stake distribution frozen at each
// epoch boundary. It is an optional capability of a metadata store, written
// by the IndexerDB's deriver.
type DRepStakeSnapshotStore interface {
	// SaveDRepStakeSnapshot replaces epoch's distribution with dist, dated at
	// boundarySlot, the slot that opens epoch.
	SaveDRepStakeSnapshot(
		epoch uint64,
		boundarySlot uint64,
		dist []models.DRepStakeDistributionEntry,
		txn types.Txn,
	) error
}
