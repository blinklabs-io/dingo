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

package sqlstore

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
)

// callRecordingQueryer counts the statements sent through it and fails them.
type callRecordingQueryer struct {
	queryer
	calls int
}

func (c *callRecordingQueryer) QueryContext(
	context.Context, string, ...any,
) (*sql.Rows, error) {
	c.calls++
	return nil, sql.ErrConnDone
}

func (c *callRecordingQueryer) QueryRowContext(
	context.Context, string, ...any,
) *sql.Row {
	c.calls++
	return nil
}

func TestReserveReplayOutputIDsWithoutOutputsSkipsDatabase(t *testing.T) {
	t.Parallel()
	for name, dialect := range map[string]Dialect{
		"mysql":    MySQLDialect(),
		"postgres": PostgresDialect(),
		"sqlite":   SQLiteDialect(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := &Store{dialect: dialect}
			db := &callRecordingQueryer{}
			ids, err := store.reserveReplayOutputIDs(
				context.Background(), db, &replayQueue{}, 0,
			)
			require.NoError(t, err)
			require.Empty(t, ids)
			require.Zero(t, db.calls)
		})
	}
}
