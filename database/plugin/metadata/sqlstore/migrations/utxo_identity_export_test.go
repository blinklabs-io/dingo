// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package migrations

import "context"

// StopMySQLUtxoIdentityAfterRenameForTest runs the migration up to and
// including MySQL's table rename, which commits independently of the cursor.
func StopMySQLUtxoIdentityAfterRenameForTest(stop error) Backfill {
	b := identityBackfill{dialect: "mysql"}
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		phase, _, _, err := parseIdentityCursor(batch.Cursor)
		if err != nil {
			return BatchResult{}, err
		}
		if phase != identityPhaseSwap {
			return b.run(ctx, batch)
		}
		if _, err := b.renameMySQLUtxoTables(ctx, batch); err != nil {
			return BatchResult{}, err
		}
		return BatchResult{}, stop
	}
}
