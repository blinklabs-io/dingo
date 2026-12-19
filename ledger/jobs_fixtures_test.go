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

	"github.com/blinklabs-io/dingo/database/ledgerdb"
)

// deferredJob names the deferred ratification job type so that tests do not
// spell the type directly.
type deferredJob = ratificationJob

// newLedgerStateWithJob builds a bare ledger state holding job as its latest
// ratification job.
func newLedgerStateWithJob(
	db ledgerdb.LedgerDB,
	publishCtx context.Context,
	job *deferredJob,
) *LedgerState {
	return &LedgerState{
		ldb:             db,
		publishCtx:      publishCtx,
		ratificationJob: job,
	}
}
