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

// BlockTransactionTotalsStore optionally projects amounts without loading
// transaction associations. A valid transaction's fee is its recorded body
// fee; a phase-2 invalid transaction's is the collateral it forfeits. Invalid
// transactions contribute their collateral return when present, otherwise
// their outputs.
// Empty blocks return decimal zeroes; sums must not overflow uint64.
type BlockTransactionTotalsStore interface {
	GetBlockTransactionTotals(
		[]byte,
		types.Txn,
	) (models.BlockTransactionTotals, error)
}
