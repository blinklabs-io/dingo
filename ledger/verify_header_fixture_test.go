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
	"context"

	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// These fixtures resolve the electing snapshot from the published cache
// before invoking the same validation used for incoming headers.

func (ls *LedgerState) verifyBlockLeaderEligibility(
	block ledger.Block,
	epochId uint64,
) error {
	return ls.verifyBlockLeaderEligibilityFromSnapshot(
		ls.closeCtx(),
		block,
		epochId,
		ls.resolveElectingSnapshotForBlock(
			block, epochId, ls.epochCacheSnapshot(),
		),
	)
}

func (ls *LedgerState) electingVrfKeyHash(
	block ledger.Block,
	epochId uint64,
	poolKeyHash lcommon.PoolKeyHash,
) (lcommon.Blake2b256, bool, error) {
	epochCache := ls.epochCacheSnapshot()
	return ls.electingVrfKeyHashFromSnapshotWithContext(
		context.Background(),
		poolKeyHash,
		epochCache,
		ls.resolveElectingSnapshot(block, epochId, poolKeyHash, epochCache),
	)
}

func (ls *LedgerState) verifyRegisteredVrfKey(
	block ledger.Block,
	epochId uint64,
) error {
	epochCache := ls.epochCacheSnapshot()
	return ls.verifyRegisteredVrfKeyFromSnapshot(
		context.Background(),
		block,
		epochCache,
		ls.resolveElectingSnapshotForBlock(block, epochId, epochCache),
	)
}
